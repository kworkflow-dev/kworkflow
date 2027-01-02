package engine

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// PollInterval is how often AwaitTask rechecks a task that hasn't changed.
const PollInterval = 5 * time.Second

// LockedRetryDelay is how long DeliverAnswer waits before resending to a locked session.
// On kagent v1.0.0-rc3 the lock outlived storage recovery by at least eight minutes.
const LockedRetryDelay = time.Minute

// Activities are the side effects workflows perform.
type Activities struct {
	Kagent *kagent.Client
	// TenantKagent, when set, opens each agent session as the run namespace's invoker,
	// so kagent keeps tenants' sessions and memory apart. A session stays with the
	// identity that opened it, so runs that were open before tenancy keep working.
	TenantKagent *kagent.Client
	// Temporal starts runs from EventDispatch.
	Temporal client.Client
	// NotifyURL receives a Slack-compatible post for each new human task: text, plus fields
	// naming the task so a receiver can answer it through the inbox.
	NotifyURL string
	// InboxURL is linked from notifications.
	InboxURL string
	// ExternalStorage is set when payloads over MaxReplyBytes go to a bucket instead of
	// history, and turns off the size checks on replies and requests.
	// TestExternalStorageThresholdIsAtMostTheReplyCap proves the worker refuses a larger
	// threshold, and TestAnOversizedReplyGoesToTheBucket that a reply too large for history
	// completes with storage.
	ExternalStorage bool
	// ChatThreads says that the worker runs chat threads, so each new run gets an opener.
	ChatThreads bool
	// LoadWorkflow reads the Workflow namespace/name and compiles it, for a called run. For a
	// Workflow that doesn't compile, it returns the error and what decides who may call it.
	LoadWorkflow func(ctx context.Context, namespace, name string, sessionIdleBudget time.Duration) (*ir.Definition, error)

	lanes laneGates
	// bounds are productBounds when nil.
	bounds *bounds
}

// laneGates holds one gate per lane key that a signal from this worker is waiting on.
type laneGates struct {
	mu    sync.Mutex
	gates map[LaneKey]*laneGate
}

type laneGate struct {
	held  chan struct{}
	users int
}

// enter waits until no other signal from this worker is on its way to lane k, and returns
// the func that lets the next one go.
func (g *laneGates) enter(ctx context.Context, k LaneKey) (func(), error) {
	g.mu.Lock()
	if g.gates == nil {
		g.gates = map[LaneKey]*laneGate{}
	}
	gate := g.gates[k]
	if gate == nil {
		gate = &laneGate{held: make(chan struct{}, 1)}
		g.gates[k] = gate
	}
	gate.users++
	g.mu.Unlock()
	leave := func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if gate.users--; gate.users == 0 {
			delete(g.gates, k)
		}
	}
	select {
	case gate.held <- struct{}{}:
		return func() {
			<-gate.held
			leave()
		}, nil
	case <-ctx.Done():
		leave()
		return nil, ctx.Err()
	}
}

// SendOpeningInput starts an agent task.
type SendOpeningInput struct {
	Namespace string
	Agent     string
	MessageID string
	Text      string
	Data      map[string]any
	// ContextID continues that session, as the identity Tenant names, instead of opening one.
	ContextID string `json:",omitempty"`
	Tenant    bool   `json:",omitempty"`
	// Pinned is set by PinOpening, and then Tenant is the identity every attempt sends as.
	// A reminder leaves it unset, and each attempt decides again.
	Pinned bool `json:",omitempty"`
}

// PinOpening decides once whether an opening goes as the namespace's invoker. kagent keys
// an opening's message ID by its sender, so a retry that decided again could open a second
// task as another identity (TestARetriedOpeningRepeatsTheFirstAttempt).
func (a *Activities) PinOpening(_ context.Context, in SendOpeningInput) (bool, error) {
	return a.TenantKagent != nil && (in.ContextID == "" || in.Tenant), nil
}

// TaskRef identifies a kagent task. Session IDs are assigned by the server.
type TaskRef struct {
	TaskID    string
	ContextID string
	// Tenant says the session was opened as the namespace's invoker, not the worker.
	Tenant bool `json:",omitempty"`
	// Traceparent is the root span of the agent's trace, as a W3C traceparent.
	Traceparent string `json:",omitempty"`
}

// kagent returns the client for the identity that opened a session.
func (a *Activities) kagent(tenant bool) *kagent.Client {
	if tenant && a.TenantKagent != nil {
		return a.TenantKagent
	}
	return a.Kagent
}

// counted records one kagent call that began at start and ended in err, and returns err.
func counted(ctx context.Context, method string, start time.Time, err error) error {
	handler := activity.GetMetricsHandler(ctx).WithTags(map[string]string{"method": method})
	handler.Timer("kw_kagent_call_seconds").Record(time.Since(start))
	reason := "ok"
	if err != nil {
		reason = cmp.Or(string(kagent.ReasonOf(err)), "unknown")
	}
	handler.WithTags(map[string]string{"reason": reason}).Counter("kw_kagent_calls_total").Inc(1)
	return err
}

// SendOpening starts the task. A retry of a pinned input returns the task an earlier
// attempt created.
func (a *Activities) SendOpening(ctx context.Context, in SendOpeningInput) (*TaskRef, error) {
	tenant := a.TenantKagent != nil
	switch {
	case in.Pinned && in.Tenant && !tenant:
		return nil, errors.New("the opening goes as the namespace's invoker, and this worker has no tenant kagent client")
	case in.Pinned:
		tenant = in.Tenant
	case in.ContextID != "":
		tenant = in.Tenant && tenant
	}
	start := time.Now()
	task, err := a.kagent(tenant).SendOpening(ctx, in.Namespace, in.Agent, kagent.Turn{MessageID: in.MessageID, ContextID: in.ContextID}, in.Text, in.Data)
	if errors.Is(err, kagent.ErrBlankMessage) {
		return nil, temporal.NewNonRetryableApplicationError(err.Error(), ErrExpression, err)
	}
	if err := counted(ctx, "SendOpening", start, err); err != nil {
		if _, ok := errors.AsType[*kagent.ForwardsTokenError](err); ok {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), ErrForwardsToken, err)
		}
		switch {
		case kagent.Refused(err):
			return nil, temporal.NewApplicationErrorWithCause(err.Error(), ErrOpeningRefused, err)
		case kagent.ReasonOf(err) == kagent.ReasonMessageIDReused:
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), ErrOpeningRefused, err)
		case kagent.ReasonOf(err) == kagent.ReasonRuntimeCrashed:
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), ErrAgentFailed, err)
		case in.ContextID != "" && kagent.ReasonOf(err) == kagent.ReasonTaskNotFound:
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), ErrConversationLost, err)
		case kagent.ReasonOf(err) == kagent.ReasonInvalidSession:
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), ErrStepFailed, err)
		case in.ContextID != "" && (kagent.ReasonOf(err) == kagent.ReasonConflict || kagent.ReasonOf(err) == kagent.ReasonNotAccepted || kagent.ReasonOf(err) == kagent.ReasonSessionLocked):
			return nil, temporal.NewApplicationErrorWithCause(err.Error(), ErrSessionBusy, err)
		}
		return nil, err
	}
	return &TaskRef{TaskID: task.ID, ContextID: task.ContextID, Tenant: tenant, Traceparent: traceparent(task.Trace)}, nil
}

// AwaitTaskInput says what the workflow has already handled.
type AwaitTaskInput struct {
	Namespace string
	Agent     string
	TaskID    string
	Tenant    bool `json:",omitempty"`
	LastKey   string
}

// TaskOutcome is the engine's reading of a kagent task.
type TaskOutcome string

const (
	OutcomeRunning    TaskOutcome = "running"    // nothing to act on yet
	OutcomeCompleted  TaskOutcome = "completed"  // ended with output
	OutcomeEnded      TaskOutcome = "ended"      // failed, canceled or rejected
	OutcomeNeedsHuman TaskOutcome = "needsHuman" // paused on a request a human task can answer
)

// TaskSnapshot is a task state the workflow must act on.
type TaskSnapshot struct {
	Outcome TaskOutcome
	// Text is the agent's output, for OutcomeCompleted. For OutcomeEnded it is what the agent said
	// about why, which stays in this payload, because a failure's message reaches logs and spans
	// (TestTheAgentsReasonStaysOutOfTelemetry).
	Text string
	// State is the state the task ended in, for OutcomeEnded.
	State kagent.State `json:",omitempty"`
	// Request is the pending request, for OutcomeNeedsHuman.
	Request *kagent.Request
}

// getTask reads a task. A task kagent can't find means the session is gone.
func (a *Activities) getTask(ctx context.Context, tenant bool, namespace, agent, taskID string) (*kagent.Task, error) {
	start := time.Now()
	task, err := a.kagent(tenant).GetTask(ctx, namespace, agent, taskID)
	err = counted(ctx, "GetTask", start, err)
	if kagent.ReasonOf(err) == kagent.ReasonTaskNotFound {
		return nil, temporal.NewNonRetryableApplicationError("session is gone: expired, hidden or deleted", ErrSessionLost, err)
	}
	return task, err
}

func classify(task *kagent.Task) (TaskSnapshot, error) {
	state := task.Status.State
	switch {
	case state == kagent.StateCompleted:
		return TaskSnapshot{Outcome: OutcomeCompleted, Text: task.FinalText()}, nil
	case state.IsTerminal():
		return TaskSnapshot{Outcome: OutcomeEnded, Text: task.StatusText(), State: state}, nil
	case state == kagent.StateAuthRequired:
		return TaskSnapshot{}, finalError(ErrUnanswerable, "agent task needs %s, which workflows can't provide", state)
	case state == kagent.StateInputRequired:
		req, err := task.PendingRequest()
		switch {
		case err != nil:
			return TaskSnapshot{}, temporal.NewNonRetryableApplicationError(err.Error(), ErrUnanswerable, err)
		case req == nil:
			return TaskSnapshot{}, finalError(ErrUnanswerable, "agent paused without a structured request")
		case req.Nested:
			// A second approval in the same sub-agent run is lost upstream (kagent #3244).
			return TaskSnapshot{}, finalError(ErrNested, "nested human requests are not supported")
		case slices.ContainsFunc(req.Tools, func(t kagent.Tool) bool { return t.URLElicitation != nil }):
			return TaskSnapshot{}, finalError(ErrUnanswerable, "a tool call waits on a person opening a URL, which workflows can't show")
		case req.Type == kagent.TypeToolApprovalRequest && slices.ContainsFunc(req.Tools, func(t kagent.Tool) bool { return t.ID == "" }):
			return TaskSnapshot{}, finalError(ErrUnanswerable, "agent's tool approval has a tool call with no ID, so the step can't tell a new approval from one it already answered")
		// Key is never empty once the pause has a message ID, so judge by the request's own
		// IDs: kagent's Go parser refuses an answer to a request with none, so asking a
		// person would only fail on delivery.
		case req.ID == "" && !slices.ContainsFunc(req.Tools, func(t kagent.Tool) bool { return t.ID != "" }):
			return TaskSnapshot{}, finalError(ErrUnanswerable, "agent's request has no ID and no tool call IDs, so the step can't tell a new question from one it already answered")
		}
		return TaskSnapshot{Outcome: OutcomeNeedsHuman, Request: req}, nil
	}
	return TaskSnapshot{Outcome: OutcomeRunning}, nil
}

// checkSnapshotSize fails a reply or a request for input over MaxReplyBytes, which a step
// can't keep in history.
func checkSnapshotSize(snap TaskSnapshot) error {
	if len(snap.Text) > MaxReplyBytes {
		return finalError(ErrOutputTooLarge, "the agent replied with %d bytes, more than the %d a step keeps", len(snap.Text), MaxReplyBytes)
	}
	if snap.Request == nil {
		return nil
	}
	b, err := json.Marshal(snap.Request)
	if err != nil {
		return err
	}
	if len(b) > MaxReplyBytes {
		return finalError(ErrOutputTooLarge, "the agent asked for input with %d bytes of JSON, more than the %d a step keeps", len(b), MaxReplyBytes)
	}
	return nil
}

// errNoChange is AwaitTask's retry signal. AgentStep reads it back as a timeout: when the
// next poll would pass the deadline, the activity reports its last failure rather than
// a timeout, so "no change" at the workflow means the step ran out of time.
const errNoChange = "NoChange"

// replyLost reports whether err is AwaitTask's failure for a task whose reply may be lost.
// The failure's one detail says so. A failure recorded before the detail existed has none, and
// gets no follow-up (TestAFailureWithoutTheLostReplyDetailSendsNoFollowUp).
func replyLost(err error) bool {
	app, ok := errors.AsType[*temporal.ApplicationError](err)
	var lost bool
	return ok && app.Details(&lost) == nil && lost
}

// ToolCalls is how many tool calls agents made in their current turns, and when the latest was. Tasks are those of
// the agents at work, which ReadToolCalls sets for a thread and no API returns. AwaitTask tells no more about an agent
// at work than the count, the time and its task (TestAwaitTaskTellsOnlyTheCountTheTimeAndTheTask).
type ToolCalls struct {
	Count  int         `json:"count"`
	Latest time.Time   `json:"latest,omitzero"`
	Tasks  []AgentTask `json:"-"`
}

// polled is what AwaitTask's failure carries.
type polled struct {
	ToolCalls
	Task AgentTask `json:"task"`
}

// AgentTask is a task in kagent that an agent works on for a run. Began is when the agent's turn began.
type AgentTask struct {
	Namespace string    `json:"namespace"`
	Agent     string    `json:"agent"`
	ID        string    `json:"id"`
	Tenant    bool      `json:"tenant,omitempty"`
	Began     time.Time `json:"began,omitzero"`
}

// AgentWork is the current step of a run when agents work on it: its name, whether it has parts, which are the
// branches of a parallel or the items of a forEach, and the tasks of its agents.
type AgentWork struct {
	Step  string
	Parts bool
	Tasks []AgentTask
}

// ReadAgentTasks reads the current step of the run with workflow ID run, and the tasks of its agents at work.
func ReadAgentTasks(ctx context.Context, c RunClient, run string) (AgentWork, error) {
	v, err := ReadRun(ctx, c, run, time.Time{})
	if err != nil {
		return AgentWork{}, err
	}
	now := v.Current()
	if now == nil || now.Agents == 0 {
		return AgentWork{}, nil
	}
	if err := ReadToolCalls(ctx, c, &v); err != nil || now.ToolCalls == nil {
		return AgentWork{}, err
	}
	return AgentWork{Step: now.Name, Parts: now.Of > 0, Tasks: now.ToolCalls.Tasks}, nil
}

// ReadTask reads the task t as AwaitTask does.
func (a *Activities) ReadTask(ctx context.Context, t AgentTask) (*kagent.Task, error) {
	return a.getTask(ctx, t.Tenant, t.Namespace, t.Agent, t.ID)
}

// AwaitTask returns when the task needs attention. Until then it fails with a retry
// delay: failed attempts add no history events, so a long wait costs almost nothing,
// where a workflow timer would add several events per poll. The failure's details are the
// agent's ToolCalls, which Temporal keeps on the pending activity until the next poll ends.
func (a *Activities) AwaitTask(ctx context.Context, in AwaitTaskInput) (*TaskSnapshot, error) {
	task, err := a.getTask(ctx, in.Tenant, in.Namespace, in.Agent, in.TaskID)
	if err != nil {
		return nil, err
	}
	snap, err := classify(task)
	if err == nil && !a.ExternalStorage {
		err = checkSnapshotSize(snap)
	}
	switch {
	case err != nil:
		return nil, err
	case task.ReplyLost():
		trace.SpanFromContext(ctx).SetAttributes(attribute.Bool("kworkflow.agent.reply_lost", true))
		return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf("agent task ended in %s, and its last reply may be lost", task.Status.State), ErrAgentFailed, nil, true)
	case snap.Outcome == OutcomeCompleted, snap.Outcome == OutcomeEnded, snap.Outcome == OutcomeNeedsHuman && snap.Request.Key() != in.LastKey:
		return &snap, nil
	}
	// Benign: the SDK logs it at debug and leaves it out of failure metrics, so a
	// waiting step is not an error on every poll.
	count, latest := task.ToolCalls()
	return nil, temporal.NewApplicationErrorWithOptions("task has not changed", errNoChange,
		temporal.ApplicationErrorOptions{NextRetryDelay: PollInterval, Category: temporal.ApplicationErrorCategoryBenign, Details: []any{polled{ToolCalls{Count: count, Latest: latest}, AgentTask{Namespace: in.Namespace, Agent: in.Agent, ID: in.TaskID, Tenant: in.Tenant}}}})
}

// DeliverInput relays one human decision to kagent.
type DeliverInput struct {
	Namespace  string
	Agent      string
	TaskID     string
	Tenant     bool `json:",omitempty"`
	ContextID  string
	MessageID  string
	RequestKey string
	Answer     kagent.Answer
}

// attemptMargin is how long before Temporal's deadline an attempt ends, capped at a sixth
// of StartToClose so a short timeout still leaves time to reach kagent.
const attemptMargin = 30 * time.Second

type deliveryTime struct {
	Tried time.Duration
	Ended time.Time
}

// addAttempt counts an attempt and at most one retry delay of the gap before it, so time
// an answer waits for a worker doesn't count. Ended is wall time, so clocks that differ
// between workers can stretch the budget.
func (d *deliveryTime) addAttempt(start time.Time) {
	if !d.Ended.IsZero() {
		d.Tried += min(max(start.Sub(d.Ended), 0), LockedRetryDelay)
	}
	d.Ended = time.Now()
	d.Tried += d.Ended.Sub(start)
}

// DeliverAnswer relays a decision. The runtimes behind the claude and codex Harnesses fail
// the task on an answer to the wrong request, so the pending request is checked before
// every send (TestDeliverRefusesWhenThePendingRequestChanged). An
// accepted answer's message ID appears in public history, which resolves any ambiguous
// response from an earlier attempt. A locked session (kagent #3312) refuses every send
// while still reading as paused, so the answer is retried a minute apart; the decision
// itself is safe in workflow history. Retries of any failure stop once delivery has tried
// for bounds.Delivery.
func (a *Activities) DeliverAnswer(ctx context.Context, in DeliverInput) error {
	start := time.Now()
	// End the attempt before Temporal does, so its time is recorded below.
	attempt, cancel := ctx, context.CancelFunc(func() {})
	if info := activity.GetInfo(ctx); !info.Deadline.IsZero() {
		attempt, cancel = context.WithDeadline(ctx, info.Deadline.Add(-min(attemptMargin, info.StartToCloseTimeout/6)))
	}
	err := a.deliverAnswer(attempt, in)
	cancel()
	if app, ok := errors.AsType[*temporal.ApplicationError](err); err == nil || ok && app.NonRetryable() {
		return err
	}
	var spent deliveryTime
	_ = activity.GetHeartbeatDetails(ctx, &spent)
	spent.addAttempt(start)
	// A stopping worker cancels ctx, and the heartbeat would fail without this.
	activity.RecordHeartbeat(context.WithoutCancel(ctx), spent)
	if spent.Tried < a.within().Delivery {
		return err
	}
	return finalError(cmp.Or(ErrorType(err), ErrAgentFailed), "answer not delivered after trying for %s: %s", spent.Tried.Round(time.Second), failureText(err))
}

func (a *Activities) deliverAnswer(ctx context.Context, in DeliverInput) error {
	task, err := a.getTask(ctx, in.Tenant, in.Namespace, in.Agent, in.TaskID)
	if err != nil {
		return err
	}
	if task.HasMessage(in.MessageID) {
		return nil
	}
	snap, err := classify(task)
	switch {
	case err != nil:
		return err
	case snap.Outcome == OutcomeCompleted, snap.Outcome == OutcomeEnded:
		return finalError(ErrTaskEnded, "task ended in %s before the answer arrived", task.Status.State)
	case snap.Outcome == OutcomeRunning:
		return fmt.Errorf("task is %s with no pending request", task.Status.State)
	case snap.Request.Key() != in.RequestKey:
		return finalError(ErrRequestChanged, "the pending request changed before the answer arrived")
	}
	err = counted(ctx, "SendAnswer", time.Now(), a.kagent(in.Tenant).SendAnswer(ctx, in.Namespace, in.Agent, in.TaskID, in.ContextID, in.MessageID, in.Answer))
	if _, ok := errors.AsType[*kagent.ForwardsTokenError](err); ok {
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrForwardsToken, err)
	}
	switch kagent.ReasonOf(err) {
	case kagent.ReasonTerminal:
		return finalError(ErrTaskEnded, "task ended before the answer arrived: %v", err)
	case kagent.ReasonRuntimeCrashed:
		return finalError(ErrAgentFailed, "the agent's runtime crashed before the answer was applied: %v", err)
	case kagent.ReasonSessionLocked:
		// Nothing in the inbox shows this, so the log line is the operator's only view.
		activity.GetLogger(ctx).Warn("session is locked, answer not delivered yet", "task", in.TaskID, "session", in.ContextID)
		return temporal.NewApplicationErrorWithOptions(fmt.Sprintf("session is locked, the answer will be retried: %v", err), ErrSessionLocked,
			temporal.ApplicationErrorOptions{NextRetryDelay: LockedRetryDelay, Category: temporal.ApplicationErrorCategoryBenign})
	case kagent.ReasonConflict, kagent.ReasonNotAccepted:
		// Typed so that a refusal that outlasts bounds.Delivery fails the step as
		// SessionLocked, which retry.maxAttempts retries
		// (TestPersistentRefusalOfAnAnswerRetriesTheStep).
		return temporal.NewApplicationErrorWithCause(fmt.Sprintf("kagent did not accept the answer, it will be retried: %v", err), ErrSessionLocked, err)
	}
	// Other errors retry and recheck history first.
	return err
}

// CancelTask cancels an agent task. A task that is already gone is fine. tenant is the
// TaskRef's.
func (a *Activities) CancelTask(ctx context.Context, namespace, agent, taskID string, tenant bool) error {
	err := counted(ctx, "CancelTask", time.Now(), a.kagent(tenant).CancelTask(ctx, namespace, agent, taskID))
	switch kagent.ReasonOf(err) {
	case kagent.ReasonTaskNotFound, kagent.ReasonTerminal:
		return nil
	}
	return err
}

// Notify tells assignees about a new task.
func (a *Activities) Notify(ctx context.Context, in TaskInput, taskID string) error {
	activity.GetLogger(ctx).Info("human task created", "task", taskID, "workflow", in.Workflow, "step", in.Step, "kind", in.Kind)
	if a.NotifyURL == "" {
		return nil
	}
	// Tool arguments and question context can hold secrets, so the text stays generic
	// and the details are only in the authenticated inbox.
	text := fmt.Sprintf("Human input needed: %s/%s step %s (%s).", in.Namespace, in.Workflow, in.Step, in.Kind)
	if a.InboxURL != "" {
		text += " " + a.InboxURL
	}
	// The fields let a receiver answer the task through the inbox, such as with buttons on
	// a phone. They name where the task is, not what it asks (TestNotifyKeepsDetailsOutOfChat).
	body, _ := json.Marshal(map[string]string{
		"text":      text,
		"task":      taskID,
		"kind":      in.Kind,
		"namespace": in.Namespace,
		"workflow":  in.Workflow,
		"step":      in.Step,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.NotifyURL, bytes.NewReader(body))
	if err != nil {
		return withoutURL(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return withoutURL(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("notifier returned HTTP %d", resp.StatusCode)
	}
	return nil
}

// withoutURL drops the URL that net/http puts in its errors. The webhook's URL is a credential, and an
// activity's error reaches logs, spans and the run's history (TestNotifyErrorsLeaveOutTheURL).
func withoutURL(err error) error {
	if e, ok := errors.AsType[*url.Error](err); ok {
		return e.Err
	}
	return err
}

// Remind starts a human task's notifier agent, with the inbox link added to its data.
func (a *Activities) Remind(ctx context.Context, in SendOpeningInput) error {
	in.Data["inbox"] = a.InboxURL
	_, err := a.SendOpening(ctx, in)
	return err
}

// Audit records who decided what. The POC writes a structured log line; a real deployment
// needs an append-only store that outlives Temporal's retention. The activity logger adds
// Temporal's WorkflowID, RunID, ActivityType and Attempt. Audit retries until it succeeds,
// so a store-backed Audit must return a non-retryable error for a write that can never
// succeed, or the task stays open.
func (a *Activities) Audit(ctx context.Context, in TaskInput, d Decision) error {
	info := activity.GetInfo(ctx)
	activity.GetLogger(ctx).Info("human task decided",
		"audit", true,
		"task", info.WorkflowExecution.ID,
		"namespace", in.Namespace,
		"workflow", in.Workflow,
		"step", in.Step,
		"kind", in.Kind,
		"responder", d.Responder,
		"via", d.Via,
		"approved", d.Approved,
		"timedOut", d.TimedOut,
		"replied", d.Replied,
		"decidedAt", d.DecidedAt,
	)
	return nil
}

// StartRuns starts each target of a batch on the activity's own task queue, or hands a
// target with a Lane to that lane, which starts the run in its turn. A run that already
// exists is success: an earlier attempt or delivery got there first.
func (a *Activities) StartRuns(ctx context.Context, in DispatchInput) error {
	return each(ctx, len(in.Targets), func(ctx context.Context, i int) error {
		return a.startRun(ctx, in.Target(i))
	})
}

func (a *Activities) startRun(ctx context.Context, t DispatchTarget) error {
	if t.Lane != nil {
		return a.enqueue(ctx, t)
	}
	return a.start(ctx, t)
}

// DeliverAll signals the event to each of the mailboxes, starting a mailbox if none is
// running. A repeated delivery is a duplicate the mailbox drops.
func (a *Activities) DeliverAll(ctx context.Context, in DispatchInput) error {
	return each(ctx, len(in.Mailboxes), func(ctx context.Context, i int) error {
		return a.signalMailbox(ctx, in.Mailboxes[i], in.Retention, EventSignal, MailboxEvent{Event: in.Event, Retention: in.Retention, Accepted: in.Accepted, Traceparent: traceparent(trace.SpanContextFromContext(ctx))})
	})
}

// each calls do for each index below n, startBatch at a time. Its heartbeat lists the
// indexes that succeeded, and a retry calls do only for the others. It fails while any
// call fails, so Temporal retries the activity, and the error's details map each failed
// index to its error. It returns before the attempt's deadline, as DeliverAnswer does,
// even while a call ignores its context, and the SDK sends a failed attempt's last
// heartbeat, so a retry repeats only the calls that failed or had not finished
// (TestStartRunsResumesWhereAnAttemptStopped). After a worker dies mid-attempt, a retry
// also repeats the calls of the last 30 seconds, the SDK's heartbeat throttle.
func each(ctx context.Context, n int, do func(context.Context, int) error) error {
	var done []int
	if activity.HasHeartbeatDetails(ctx) {
		if err := activity.GetHeartbeatDetails(ctx, &done); err != nil {
			return err
		}
	}
	skip := make([]bool, n)
	for _, i := range done {
		skip[i] = true
	}
	info := activity.GetInfo(ctx)
	callCtx, cancel := context.WithDeadline(ctx, info.Deadline.Add(-min(attemptMargin, info.StartToCloseTimeout/6)))
	defer cancel()
	var mu sync.Mutex
	succeeded := make([]bool, n)
	errs := make([]error, n)
	slots := make(chan struct{}, startBatch)
	var wg sync.WaitGroup
launch:
	for i := range n {
		if skip[i] {
			continue
		}
		select {
		case slots <- struct{}{}:
		case <-callCtx.Done():
			break launch
		}
		wg.Go(func() {
			defer func() { <-slots }()
			err := do(callCtx, i)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs[i] = err
				return
			}
			succeeded[i] = true
			done = append(done, i)
			activity.RecordHeartbeat(ctx, done)
		})
	}
	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-callCtx.Done():
	}
	mu.Lock()
	defer mu.Unlock()
	failed := map[int]string{}
	for i := range n {
		switch {
		case skip[i] || succeeded[i]:
		case errs[i] != nil:
			failed[i] = errs[i].Error()
		default:
			failed[i] = callCtx.Err().Error()
		}
	}
	if len(failed) == 0 {
		return nil
	}
	return temporal.NewApplicationError(fmt.Sprintf("%d of %d failed", len(failed), n), "Failed", failed)
}

func (a *Activities) start(ctx context.Context, t DispatchTarget) error {
	_, err := StartRun(ctx, a.Temporal, activity.GetInfo(ctx).TaskQueue, t)
	return err
}

func (a *Activities) StartLaneRun(ctx context.Context, t DispatchTarget) (bool, error) {
	startErr := a.start(ctx, t)
	desc, err := a.Temporal.DescribeWorkflow(ctx, t.WorkflowID, "")
	if err != nil {
		return false, errors.Join(startErr, err)
	}
	return desc.Status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil
}

// enqueue sends a lane one signal at a time from this worker, however many batches target
// it (TestAWorkerSendsEachLaneOneSignalAtATime). Signals sent at once can keep a lane from
// getting a workflow task with none waiting, which it needs to continue as new.
func (a *Activities) enqueue(ctx context.Context, t DispatchTarget) error {
	leave, err := a.lanes.enter(ctx, t.Lane.LaneKey)
	if err != nil {
		return err
	}
	defer leave()
	return signalLane(ctx, a.Temporal, activity.GetInfo(ctx).TaskQueue, t)
}

// signalLane hands t to its lane, and starts the lane on queue if none is open.
func signalLane(ctx context.Context, c LaneClient, queue string, t DispatchTarget) error {
	k := t.Lane.LaneKey
	t.Run.Traceparent = traceparent(trace.SpanContextFromContext(ctx))
	_, err := c.SignalWithStartWorkflow(ctx, k.ID(), StartSignal, t, client.StartWorkflowOptions{
		ID:                    k.ID(),
		TaskQueue:             queue,
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		TypedSearchAttributes: temporal.NewSearchAttributes(namespaceKey.ValueSet(k.Namespace)),
	}, LaneWorkflowName, LaneState{Namespace: k.Namespace, Group: k.Group, Key: k.Key})
	return err
}

// RunState is what Temporal shows under a run's workflow ID.
type RunState string

const (
	RunRunning RunState = "running"
	RunClosed  RunState = "closed"
	// RunAbsent is no execution under the ID: none ever started, or none within retention.
	RunAbsent RunState = "absent"
)

// DescribeRun reports the state of the latest execution under the run's workflow ID. The
// lane asks when a run has not said it closed: a terminated run can't, a reset run is a
// new execution, which is the latest and still running, and a start that got no answer
// may never have landed.
func (a *Activities) DescribeRun(ctx context.Context, id string) (RunState, error) {
	desc, err := a.Temporal.DescribeWorkflow(ctx, id, "")
	if _, gone := errors.AsType[*serviceerror.NotFound](err); gone {
		return RunAbsent, nil
	}
	if err != nil {
		return "", err
	}
	if desc.Status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return RunRunning, nil
	}
	return RunClosed, nil
}

// CancelRun asks a run to stop. A run that no longer exists counts as cancelled.
func (a *Activities) CancelRun(ctx context.Context, id string) error {
	err := a.Temporal.CancelWorkflow(ctx, id, "")
	if _, gone := errors.AsType[*serviceerror.NotFound](err); gone {
		return nil
	}
	return err
}

// SubscribeInput adds one run's waitEvent step to a mailbox.
type SubscribeInput struct {
	MailboxKey
	Subscriber Subscriber
}

// Subscribe signals a subscription to its mailbox, starting the mailbox if none is
// running. Workflow code can't Signal-With-Start, so this is an activity.
func (a *Activities) Subscribe(ctx context.Context, in SubscribeInput) error {
	// The mailbox can outlive the run, so its span stays out of the run's trace.
	ctx, span := newTrace(ctx, "subscribe to mailbox", runAttr.String(in.Subscriber.Run))
	defer span.End()
	in.Subscriber.Execution = activity.GetInfo(ctx).WorkflowExecution.RunID
	return a.signalMailbox(ctx, in.MailboxKey, ir.MaxRetention, SubscribeSignal, in.Subscriber)
}

// signalMailbox is Signal-With-Start. A mailbox that closed has no events and no
// subscribers left, so starting a new one under the same ID loses nothing.
func (a *Activities) signalMailbox(ctx context.Context, k MailboxKey, retention time.Duration, signal string, arg any) error {
	_, err := a.Temporal.SignalWithStartWorkflow(ctx, k.ID(), signal, arg, client.StartWorkflowOptions{
		ID:                    k.ID(),
		TaskQueue:             activity.GetInfo(ctx).TaskQueue,
		TypedSearchAttributes: temporal.NewSearchAttributes(namespaceKey.ValueSet(k.Namespace)),
	}, MailboxWorkflowName, MailboxState{Namespace: k.Namespace, Source: k.Source, Key: k.Key, Retention: retention})
	return err
}
