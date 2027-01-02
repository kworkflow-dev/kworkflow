package engine

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel/codes"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

// Register adds every workflow and activity to a worker. Human tasks accept responses
// signed with any of keys.
func Register(w Registry, a *Activities, keys ResponseKeys) {
	external, chat := a != nil && a.ExternalStorage, a != nil && a.ChatThreads
	within := a.within()
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context, in RunInput) (*RunResult, error) {
		return WorkflowRun(ctx, in, external, chat, within)
	}, workflow.RegisterOptions{Name: RunWorkflowName})
	w.RegisterWorkflowWithOptions(AgentStep, workflow.RegisterOptions{Name: AgentStepWorkflowName})
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context, in TaskInput) (*Decision, error) {
		return humanTask(ctx, in, keys)
	}, workflow.RegisterOptions{Name: HumanTaskWorkflowName})
	w.RegisterWorkflowWithOptions(EventDispatch, workflow.RegisterOptions{Name: DispatchWorkflowName})
	w.RegisterWorkflowWithOptions(EventMailbox, workflow.RegisterOptions{Name: MailboxWorkflowName})
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context, st LaneState) error {
		return RunLane(ctx, st, within)
	}, workflow.RegisterOptions{Name: LaneWorkflowName})
	w.RegisterWorkflowWithOptions(Conversation, workflow.RegisterOptions{Name: ConversationWorkflowName})
	if activities, ok := w.(worker.ActivityRegistry); ok {
		activities.RegisterActivity(a)
	}
	exportDrops()
}

// DataConverter encodes JSON and then applies codecs, for a worker's client. The SDK's
// deadlock detector doesn't count the time it takes, so a lane can decode a burst of
// signals in one workflow task (TestALaneTakesTwoFullBursts).
func DataConverter(codecs ...converter.PayloadCodec) converter.DataConverter {
	dc := converter.GetDefaultDataConverter()
	if len(codecs) > 0 {
		dc = converter.NewCodecDataConverter(dc, codecs...)
	}
	return workflow.DataConverterWithoutDeadlockDetection(dc)
}

// Versioning makes a worker one version of a Temporal Worker Deployment, or leaves it
// unversioned when either argument is empty. Every workflow type moves to the current version
// on its next workflow task: runs wait days on people, and pinning them would keep each old
// version running until its last run ends. So a run open across an upgrade fails its workflow
// tasks when the release changed the commands the run issues.
func Versioning(deployment, buildID string) worker.DeploymentOptions {
	if deployment == "" || buildID == "" {
		return worker.DeploymentOptions{}
	}
	return worker.DeploymentOptions{
		UseVersioning:             true,
		Version:                   worker.WorkerDeploymentVersion{DeploymentName: deployment, BuildID: buildID},
		DefaultVersioningBehavior: workflow.VersioningBehaviorAutoUpgrade,
	}
}

// Registry accepts workflow registrations. A worker also takes activities; a replayer
// doesn't need them, because replay reads activity results from history.
type Registry interface {
	RegisterWorkflowWithOptions(w any, options workflow.RegisterOptions)
}

type failure struct {
	Err string
	// ErrType is Err's failure type when it is not ErrExpression, and Size the bytes of a value
	// that is too large.
	ErrType string `json:",omitempty"`
	Size    int    `json:",omitempty"`
	Retry   bool   `json:",omitempty"`
}

func (f *failure) fail(where string, err error) {
	f.Err = fmt.Sprintf("%s: %v", where, err)
	f.Retry = errors.Is(err, context.DeadlineExceeded)
}

// attemptError is the error a local activity attempt returns, so the retry policy runs
// another. Every other failure stays in the result, where replay reads it.
func (f failure) attemptError() error {
	if f.Retry {
		return errors.New(f.Err)
	}
	return nil
}

type renderedStep struct {
	Skip    bool
	Message string
	Title   string
	Body    string `json:",omitempty"`
	Data    map[string]any
	Value   string
	Items   []any `json:",omitempty"`
	failure
}

// evalOptions bound one evaluation: the budget's own deadline, expr.EvalTimeout, ends the
// work, and the activity's timeout is the backstop for a call the budget cannot interrupt.
var evalOptions = workflow.LocalActivityOptions{
	ScheduleToCloseTimeout: time.Minute,
	StartToCloseTimeout:    2 * expr.EvalTimeout,
	RetryPolicy:            &temporal.RetryPolicy{InitialInterval: 5 * time.Second, BackoffCoefficient: 1, MaximumAttempts: 3},
}

// evaluate runs fn outside the workflow goroutine, which Temporal's deadlock detector
// bounds, and records the result. Replay reads the recorded result instead of calling fn,
// so a cel-go upgrade doesn't change an open run.
func evaluate[In, Out any](ctx workflow.Context, fn func(context.Context, In) (Out, error), in In) (Out, error) {
	var out Out
	err := workflow.ExecuteLocalActivity(workflow.WithLocalActivityOptions(ctx, evalOptions), fn, in).Get(ctx, &out)
	return out, err
}

// expressionFailed is the run's failure for an evaluation, at a step or the output, that
// its local activity gave up on. A cancelled run keeps its cancellation.
func expressionFailed(where string, err error) error {
	if temporal.IsCanceledError(err) {
		return err
	}
	if act, ok := errors.AsType[*temporal.ActivityError](err); ok {
		err = act.Unwrap()
	}
	if app, ok := errors.AsType[*temporal.ApplicationError](err); ok {
		return finalError(ErrExpression, "%s: %s", where, app.Message())
	}
	return finalError(ErrExpression, "%s: %v", where, err)
}

// tooLarge is the failure of a value whose JSON is over limit bytes, or that has none. A
// limit of 0 checks nothing. A local activity returns this failure in place of the value,
// because history can't hold the value (TestOversizedValuesFailWithinOneWorkflowTask).
func tooLarge(kind, what string, v any, limit int) (failure, bool) {
	if limit == 0 {
		return failure{}, false
	}
	b, err := json.Marshal(v)
	switch {
	case err != nil:
		return failure{Err: fmt.Sprintf("%s has no JSON encoding: %v", what, err)}, true
	case len(b) > limit:
		return failure{Err: fmt.Sprintf("%s is %d bytes of JSON, more than the %d a run keeps in history", what, len(b), limit), ErrType: kind, Size: len(b)}, true
	}
	return failure{}, false
}

type stepInput struct {
	Step  ir.Step
	Vars  map[string]any
	Limit int
}

func evalStep(ctx context.Context, in stepInput) (renderedStep, error) {
	out := renderStep(ctx, in.Step, in.Vars)
	if f, ok := tooLarge(ErrInputTooLarge, "the rendered step", out, in.Limit); ok {
		out = renderedStep{failure: f}
	}
	return out, out.attemptError()
}

func renderStep(ctx context.Context, step ir.Step, vars map[string]any) renderedStep {
	var out renderedStep
	b := expr.NewBudget(ctx)
	if step.If != "" {
		keep, err := b.Bool(step.If, vars)
		if err != nil {
			out.fail("if", err)
			return out
		}
		if !keep {
			out.Skip = true
			return out
		}
	}
	switch step.Kind {
	case ir.KindAgent:
		message, err := b.Value(step.Agent.Message, vars)
		if err != nil {
			out.fail("message", err)
			return out
		}
		out.Message = expr.Format(message)
		for k, tpl := range step.Agent.Data {
			v, err := b.Value(tpl, vars)
			if err != nil {
				out.fail("data."+k, err)
				return out
			}
			if out.Data == nil {
				out.Data = map[string]any{}
			}
			out.Data[k] = v
		}
	case ir.KindApproval:
		title, err := b.Value(step.Approval.Title, vars)
		if err != nil {
			out.fail("title", err)
			return out
		}
		out.Title = expr.Format(title)
		body, err := b.Value(step.Approval.Body, vars)
		if err != nil {
			out.fail("body", err)
			return out
		}
		out.Body = cleaned(expr.Format(body))
	case ir.KindWaitEvent:
		out = renderWaitValue(b, step.WaitEvent, vars)
	case ir.KindWorkflow:
		out.Data = map[string]any{}
		for k, tpl := range step.Workflow.Input {
			v, err := b.Value(tpl, vars)
			if err != nil {
				out.fail("input."+k, err)
				return out
			}
			out.Data[k] = v
		}
	case ir.KindParallel:
	case ir.KindForEach:
		v, err := b.Value(step.ForEach.Items, vars)
		if err != nil {
			out.fail("items", err)
			return out
		}
		items, ok := v.([]any)
		if !ok {
			out.Err = fmt.Sprintf("items returned %T, not a list", v)
			return out
		}
		// Checked here, so the recorded result holds no list too long to run
		// (TestForEachRefusesMoreItemsThanItsCap).
		if len(items) > ir.MaxItems {
			out.Err = fmt.Sprintf("items has %d elements, more than the %d a forEach runs", len(items), ir.MaxItems)
			out.ErrType = ErrTooManyItems
			return out
		}
		out.Items = items
	default:
		out.Err = fmt.Sprintf("unknown step kind %q", step.Kind)
	}
	return out
}

type renderedOutput struct {
	Values map[string]any
	failure
}

type outputInput struct {
	Templates map[string]string
	Vars      map[string]any
	Limit     int
}

func evalOutput(ctx context.Context, in outputInput) (renderedOutput, error) {
	out := renderOutput(ctx, in.Templates, in.Vars)
	kind := ErrResultTooLarge
	// Against the caller's limit, a failure would read as an output to drop
	// (TestAFailingOutputFailsACalledRun).
	if out.Err != "" {
		out.Values, in.Limit, kind = nil, maxValueBytes, ErrExpression
	}
	if f, ok := tooLarge(kind, "the run's output", out, in.Limit); ok {
		out = renderedOutput{failure: f}
	}
	return out, out.attemptError()
}

// renderOutput evaluates the run's output map under one budget.
func renderOutput(ctx context.Context, templates map[string]string, vars map[string]any) renderedOutput {
	out := renderedOutput{Values: map[string]any{}}
	b := expr.NewBudget(ctx)
	for k, tpl := range templates {
		v, err := b.Value(tpl, vars)
		if err != nil {
			out.fail("output."+k, err)
			return out
		}
		out.Values[k] = v
	}
	return out
}

// quotes matches prose whose last line begins a quote, a list item or a list of JSON, or ends with an open HTML tag.
var quotes = regexp.MustCompile(`(^|\n)[ \t]*(>|\[|([-*+]|\d+[.)])[ \t])[^\n]*\s*$|<[a-zA-Z][^<>]*>\s*$`)

// jsonData is the agent's reply as a JSON object, or {} when it isn't one, so a condition
// can test has(steps.x.output.data.key) (TestConditionCanTestDataWhenTheAgentRepliesWithoutAnObject).
// Models often wrap JSON in a Markdown code fence, so one is stripped first. Prose may come before
// the fence, or before an object that starts a line, only when that prose has no other block and no
// brace, because the reply can quote untrusted JSON next to its own answer (TestFencedJSONReplyIsStillData).
// An object without a fence right after a line that matches quotes is a quote too.
func jsonData(text string) map[string]any {
	s := strings.TrimSpace(text)
	plain := func(prose string) bool {
		return !strings.Contains(prose, "```") && !strings.Contains(prose, "~~~") && !strings.Contains(prose, "{")
	}
	if strings.HasPrefix(s, "```") {
		s = strings.TrimSuffix(s, "```")
		if _, body, ok := strings.Cut(s, "\n"); ok {
			s = body
		}
	} else if prose, block, ok := strings.Cut(s, "\n```"); ok && plain(prose) {
		info, body, _ := strings.Cut(block, "\n")
		if body, closed := strings.CutSuffix(body, "\n```"); closed && !strings.Contains(info, "`") {
			s = body
		}
	} else if prose, object, ok := strings.Cut(s, "\n{"); ok && plain(prose) && !quotes.MatchString(prose) {
		s = "{" + object
	}
	var data map[string]any
	if json.Unmarshal([]byte(s), &data) != nil || data == nil {
		return map[string]any{}
	}
	return data
}

// finalError is a step or run failure. kind is one of the Err* failure types.
func finalError(kind, format string, args ...any) error {
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf(format, args...), kind, nil)
}

// RunID is a run's workflow ID. The README's log and trace queries match on its prefix.
func RunID(ns, trigger, suffix string) string {
	return fmt.Sprintf("run/%s/%s/%s", ns, trigger, suffix)
}

// EventRunID is the ID of the run a trigger starts for an event from an EventSource. It
// hashes the source with the event ID, because two sources can give two events one ID
// (TestOneTriggerStartsARunForEachSourcesEventWithTheSameID).
func EventRunID(ns, trigger, source, event string) string {
	return RunID(ns, trigger, ids.Short(source+"\x00"+event))
}

// NewRun evaluates a compiled trigger's inputs against the event and pins def.
func NewRun(b *expr.Budget, trig *ir.Trigger, def *ir.Definition, event map[string]any) (RunInput, error) {
	input := make(map[string]any, len(trig.Input))
	for k, tpl := range trig.Input {
		v, err := b.Value(tpl, map[string]any{"event": event})
		if err != nil {
			return RunInput{}, fmt.Errorf("input.%s: %w", k, err)
		}
		input[k] = v
	}
	input, err := def.FillInput(input)
	if err != nil {
		return RunInput{}, err
	}
	return RunInput{Definition: *def, Input: input, Event: event}, nil
}

// RunClosedSignal carries the workflow ID of a run that closed to its lane.
const RunClosedSignal = "run-closed"

// WorkflowRun interprets a compiled definition. externalStorage turns off the size check on replies, and chat says
// that this worker runs chat threads.
func WorkflowRun(ctx workflow.Context, in RunInput, externalStorage, chat bool, b bounds) (*RunResult, error) {
	r := newRunner(ctx, in, externalStorage)
	r.bounds = b
	span := workflowSpan(ctx)
	span.SetAttributes(namespaceAttr.String(in.Definition.Namespace), workflowAttr.String(in.Definition.Name), runAttr.String(r.id))
	if hasThread(ctx, chat) {
		r.openThread(ctx)
	}
	result, err := r.start(ctx)
	// Again, because a run can fail before its first step (TestAMessageToARunThatFailedEarlyIsRefused).
	r.ending = true
	r.unsubscribeAll(ctx)
	if in.Lane != "" {
		// Disconnected, so a cancelled run reports too. Awaited, because Temporal drops a
		// signal issued in the task that completes the workflow.
		dctx, cancel := workflow.NewDisconnectedContext(ctx)
		serr := workflow.SignalExternalWorkflow(dctx, in.Lane, "", RunClosedSignal, workflow.GetInfo(ctx).WorkflowExecution.ID).Get(dctx, nil)
		if _, gone := errors.AsType[*temporal.UnknownExternalWorkflowExecutionError](serr); serr != nil && !gone {
			workflow.GetLogger(ctx).Warn("could not tell the lane the run closed", "lane", in.Lane, "error", serr)
		}
		cancel()
	}
	// Last, because the thread reads the run a few seconds later and has to find it closed
	// (TestARunTellsItsThreadThatItEnded).
	r.tellOpener(ctx)
	// A step can end without seeing the cancel (TestACancelledRunEndsCanceled). The check comes
	// after the signal, because a cancel can arrive during it (TestRunTellsItsLaneWhenItCloses).
	if cerr := ctx.Err(); cerr != nil {
		result, err = nil, cerr
	}
	status := "completed"
	switch {
	case temporal.IsCanceledError(err):
		status = "canceled"
	case err != nil:
		status = "failed"
		if failureType(err) == ErrRejected {
			status = "rejected"
		}
		span.SetAttributes(failureAttr.String(failureType(err)))
		workflow.GetLogger(ctx).Error("run failed", "workflow", in.Definition.Name, "error", err)
	}
	count(ctx, "kw_runs_total", map[string]string{"namespace": in.Definition.Namespace, "workflow": in.Definition.Name, "status": status})
	if err != nil {
		return nil, r.withCalls(err)
	}
	return result, nil
}

func count(ctx workflow.Context, name string, tags map[string]string) {
	counter := workflow.GetMetricsHandler(ctx).WithTags(tags).Counter(name)
	metrics.InWorkflow(ctx, func() { counter.Inc(1) })
}

type runner struct {
	id     string
	in     RunInput
	title  string
	about  string
	bounds bounds
	// run is the run variable. It holds scheduledTime only on runs a schedule started.
	run map[string]any
	// limit is maxValueBytes, or 0 when external storage holds large payloads.
	limit int
	// promised is what the replies of the running agents may still add to the history.
	promised int
	// full says that a step no longer fits in the history.
	full bool
	// sent is what the run has sent since its history had sentIn events, when the workflow task started.
	// rendering is the part of it that a render still has to write, which can be in a later workflow task.
	sent, sentIn, rendering int
	pausing                 workflow.Mutex
	// top is the run's own scope.
	top *scope
	// deadline is when the step that called the run times out, or the fan-out around that step, whichever is
	// first. It is zero for a run that no step called.
	deadline time.Time
	// rows are the run's checklist for StatusQuery, and now the row that runs, or that ran last.
	// last is the listed step that ended last.
	rows []StepState
	now  *StepState
	// failing has the fields whose text failed at its last evaluation.
	failing map[string]bool
	last    *Return
	// round has the steps that started or were skipped in the current round, in that order.
	round []string
	// ahead are the steps of the round before that the current one hasn't reached, in the order they ran, as
	// they were.
	ahead []StepState
	// earlier is RunStatus.Earlier.
	earlier        []StepState
	messageReports []MessageReport
	agentAnswers   []AgentAnswers
	// retries are the waits of the running step's failed agents.
	retries []*wait
	// working is the turn of an agent that started last.
	working workflow.ChildWorkflowFuture
	// result is the evaluated Result of the definition.
	result *ir.Result
	// decisions are the latest approvals' outcomes. declined says that the last top-level
	// step that ran is an approval that nobody approved.
	decisions []TaskDecision
	declined  bool
	// docs are the versions of the documents that steps made.
	docs documentLog
	// ended lists the calls that ended.
	ended    []CallEnd
	messages queue
	// stopping says that the run was canceled, and not only a fan-out in it.
	stopping func() bool
	// receiver is the stage of MessagesTo that started last, and owes the one that messages last sent the run
	// back to. answering says that they caused the visit that starts or runs. historyFull says that they can't any more.
	receiver    string
	owes        string
	answering   bool
	historyFull bool
	// ending says that no agent starts any more, so the run refuses messages while it tells others that it
	// ends (TestAMessageAfterTheLastStageIsRefused).
	ending bool
	// back is the stage that messages sent the run back from, until the run reaches it again, and backEnded says
	// that they ended a visit of it. passed holds the stages visited since. free is how many of a stage's visits
	// count toward no limit.
	back      string
	backEnded bool
	passed    map[string]bool
	free      map[string]int
	// asked is the approval visit that a message ended, until the run reaches the approval again, and reopens is
	// that visit during the one that reaches it (TestAMessageAtAnApprovalOpensItAgainForTheSameText).
	asked, reopens *askedVisit
	news           news
	shows          *shows
	waits
}

// wait is an agent step's wait for its next attempt, which starts at next.
type wait struct {
	next time.Time
}

type session struct {
	agent     string
	contextID string
	tenant    bool
}

// scheduledStartKey is the fire time a Temporal Schedule records on each run it starts.
var scheduledStartKey = temporal.NewSearchAttributeKeyTime("TemporalScheduledStartTime")

// scope is what one list of steps reads, and where it records its own steps' results.
// item is set inside a forEach body, and deadline, when the fan-out times out, inside
// either fan-out.
type scope struct {
	steps map[string]StepResult
	// sessions holds each agent step's session from its latest success, for continueFrom and
	// askFirst. A skipped visit or a failed attempt leaves it (TestASkippedVisitKeepsTheSession,
	// TestARetriedContinuationOpensANewSession).
	sessions map[string]session
	item     *item
	deadline time.Time
	// visit is the stage's visit, from 1, in a graph run, and 0 in a linear one.
	visit int
	calls callScope
}

// valueLimit bounds a rendered step and the declared output, each of which a local activity returns.
func (r *runner) valueLimit() int {
	if r.limit == 0 {
		return maxStoredValueBytes
	}
	return maxValueBytes
}

func newRunner(ctx workflow.Context, in RunInput, externalStorage bool) *runner {
	info := workflow.GetInfo(ctx)
	r := &runner{id: info.WorkflowExecution.ID, in: in, pausing: workflow.NewMutex(ctx), waits: newWaits(ctx)}
	if !externalStorage {
		r.limit = maxValueBytes
	}
	r.run = map[string]any{"id": r.id, "initiator": in.Initiator, "initiatorSystem": in.InitiatorSystem, "workflow": in.Definition.Name, "startedAt": info.WorkflowStartTime}
	// Search attributes set at start are in the started event, so a replay reads the same time.
	if at, ok := workflow.GetTypedSearchAttributes(ctx).GetTime(scheduledStartKey); ok {
		r.run["scheduledTime"] = at
	}
	r.top = &scope{steps: map[string]StepResult{}, sessions: map[string]session{}}
	r.stopping = func() bool { return ctx.Err() != nil }
	return r
}

// start answers queries and messages, then runs the definition. A called run loads its
// definition in between, so it answers queries while it loads
// (TestACalledRunAnswersQueriesWhileItLoads).
func (r *runner) start(ctx workflow.Context) (*RunResult, error) {
	if err := r.setStatusQuery(ctx); err != nil {
		return nil, err
	}
	if err := workflow.SetQueryHandler(ctx, DocumentsQuery, func() ([]RunDocument, error) { return r.documentList(true), nil }); err != nil {
		return nil, err
	}
	if err := r.setMessageHandlers(ctx); err != nil {
		return nil, err
	}
	run := r.interpret
	if r.in.Call != nil {
		run = r.called
	}
	return run(ctx)
}

func (r *runner) interpret(ctx workflow.Context) (*RunResult, error) {
	def, top := r.in.Definition, r.top
	graph := len(def.Stages) > 0
	want := ir.Version
	if graph {
		want = ir.GraphVersion
	}
	if def.Version != want {
		return nil, finalError(ErrExpression, "definition version %d is not supported", def.Version)
	}
	if !graph && len(def.Steps) == 0 {
		return nil, finalError(ErrExpression, "workflow %s has no steps", def.Name)
	}
	r.rows = checklist(&def)
	if graph {
		r.consumed = map[string]map[string]bool{}
	}
	if err := r.setTitle(ctx); err != nil {
		return nil, err
	}
	r.setAbout(ctx, nil)
	r.startShows(ctx)
	if err := r.subscribeEarly(ctx, top); err != nil {
		return nil, err
	}
	var err error
	if graph {
		err = r.runGraph(ctx, top)
	} else {
		err = r.runSteps(ctx, top, def.Steps)
	}
	// Nothing waits between the last look at the messages and this line.
	r.ending = true
	r.endShows(ctx)
	r.passOver(r.ahead)
	r.conclude(ctx)
	if err != nil {
		return nil, err
	}

	result := &RunResult{Digest: def.Digest, Steps: map[string]StepEnd{}}
	for name, sr := range top.steps {
		result.Steps[name] = StepEnd{Status: sr.Status, Visits: sr.Visits}
	}
	limit := r.valueLimit()
	if r.in.Call != nil {
		limit = r.in.Call.MaxOutput
	}
	if len(def.Output) > 0 {
		out, err := evaluate(ctx, evalOutput, outputInput{Templates: def.Output, Vars: r.vars(top), Limit: limit})
		switch {
		case err != nil:
			return nil, expressionFailed("output", err)
		// The calls are done, so an output too large to keep doesn't fail the run
		// (TestARunWithCallsDropsAnOutputThatIsTooLarge, TestACallsLargeOutputIsDropped).
		case out.ErrType == ErrResultTooLarge && (len(r.ended) > 0 || r.in.Call != nil):
			result.OutputDropped = true
			workflow.GetLogger(ctx).Warn("the run ended without its output, which is too large to keep", "run", r.id, "reason", out.Err)
		case out.Err != "":
			return nil, finalError(cmp.Or(out.ErrType, ErrExpression), "%s", out.Err)
		}
		result.Output = out.Values
	}
	if r.in.Call == nil {
		result.Calls = r.ended
		if _, over := tooLarge("", "", result, r.limit); over {
			result.Calls = nil
		}
	}
	return result, nil
}

// runSteps runs steps in order and stops at the first that fails, recording how it ended.
// The top-level list runs in the run's own coroutine, so a definition without a fan-out
// issues the same commands as before there was one.
func (r *runner) runSteps(ctx workflow.Context, sc *scope, steps []ir.Step) error {
	for _, step := range steps {
		began := workflow.Now(ctx)
		sr, err := r.step(ctx, sc, step)
		if sc == r.top {
			sr.Visits = sc.visit
		}
		status := r.record(ctx, sc, step, began, sr, err)
		if status != string(StatusSkipped) && status != string(StatusCanceled) {
			took := workflow.Now(ctx).Sub(began)
			timer := workflow.GetMetricsHandler(ctx).WithTags(map[string]string{
				"namespace": r.in.Definition.Namespace, "workflow": r.in.Definition.Name, "step": step.Name, "kind": string(step.Kind),
			}).Timer("kw_step_seconds")
			metrics.InWorkflow(ctx, func() { timer.Record(took) })
		}
		if err != nil {
			if sr.Output == nil {
				sr.Output = emptyOutput(step)
			}
			sr.Status = StepStatus(status)
			sc.steps[step.Name] = sr
			if sc == r.top {
				r.end(ctx, step.Name, sr.Status)
			}
			return err
		}
		sc.steps[step.Name] = sr
		if sc == r.top {
			if sr.Status == StatusSucceeded {
				r.document(ctx, step)
			}
			if sr.Status != StatusSkipped {
				if sr.said != nil {
					r.row(step.Name).Report = r.answer(ctx, sc, step, sr.Output, *sr.said, sr.answers)
				} else {
					r.row(step.Name).Report, _ = r.report(ctx, step, "")
				}
				r.setAbout(ctx, &step)
			}
			r.end(ctx, step.Name, sr.Status)
			if sr.Status != StatusSkipped {
				r.declined = sr.Status == StatusRejected
			}
		}
	}
	return nil
}

func (r *runner) vars(sc *scope) map[string]any {
	steps := map[string]any{}
	for name, sr := range sc.steps {
		steps[name] = map[string]any{"status": string(sr.Status), "output": sr.Output}
	}
	r.stageVars(sc, steps)
	r.addDocuments(steps)
	vars := map[string]any{
		"input": r.in.Input,
		"event": r.in.Event,
		"steps": steps,
		"run":   r.run,
	}
	if sc.item != nil {
		vars["item"], vars["index"] = sc.item.value, sc.item.index
	}
	return vars
}

func (r *runner) step(ctx workflow.Context, sc *scope, step ir.Step) (StepResult, error) {
	// The render's size shows only after it, so it has shortRender to start with.
	if err := r.charge(ctx, step.Name, shortRender, 0); err != nil {
		return StepResult{}, err
	}
	limit := r.valueLimit()
	switch step.Kind {
	case ir.KindApproval:
		// The start of the human task has the title and the body twice (TestATitleOverAThirdOfTheLimitFailsTheStep).
		limit /= 3
	case ir.KindWorkflow:
		if sc == r.top {
			sc.calls = r.callsOf(ctx, 1)
		}
		limit = sc.calls.maxInput
		if sc.calls.refused != nil {
			call := *step.Workflow
			call.Input, step.Workflow = nil, &call
		}
	}
	var rendered renderedStep
	render := func(limit, size int) (err error) {
		defer r.renders(ctx, size)()
		if rendered, err = evaluate(ctx, evalStep, stepInput{Step: step, Vars: r.vars(sc), Limit: limit}); err != nil {
			return expressionFailed("step "+step.Name, err)
		}
		return nil
	}
	err := render(min(limit, shortRender), shortRender)
	// A failure that an older version recorded has no Size, and a second render would not replay.
	if err == nil && rendered.Size > 0 {
		// One over the limit writes only the failure.
		size := 0
		if rendered.Size <= limit {
			size = r.stored(rendered.Size)
		}
		if err = r.charge(ctx, step.Name, size, size); err == nil {
			err = render(limit, size)
		}
	}
	if err == nil && rendered.Err != "" {
		err = finalError(cmp.Or(rendered.ErrType, ErrExpression), "step %s: %s", step.Name, rendered.Err)
	}
	if err != nil {
		if step.Kind == ir.KindWorkflow && !temporal.IsCanceledError(err) {
			return callFailed(ctx, step, "", err)
		}
		return StepResult{}, err
	}
	if rendered.Skip {
		r.leave(ctx, sc.site(step.Name))
		// Later steps read a parallel's inner steps by name, so each records the skip too.
		if step.Parallel != nil {
			for inner := range ir.Leaves([]ir.Step{step}) {
				sc.steps[inner.Name] = StepResult{Status: StatusSkipped, Output: emptyOutput(inner)}
				r.leave(ctx, inner.Name)
			}
		}
		return StepResult{Status: StatusSkipped, Output: emptyOutput(step)}, nil
	}
	if sc == r.top {
		// Before the step begins, so that nobody reads of the wait without them.
		asks, now := r.waitTexts(ctx, sc, step, rendered.Value)
		r.begin(ctx, step)
		r.now.Asks, r.now.Now = asks, now
	}
	var sr StepResult
	switch step.Kind {
	case ir.KindAgent:
		sr, err = r.agent(ctx, sc, step, rendered)
	case ir.KindApproval:
		sr, err = r.approval(ctx, sc, step, rendered)
	case ir.KindWaitEvent:
		sr, err = r.waitEvent(ctx, sc, step, rendered)
	case ir.KindWorkflow:
		sr, err = r.call(ctx, sc, step, rendered.Data)
		if id, _ := sr.Output["run"].(string); id != "" {
			r.ended = append(r.ended, CallEnd{Step: step.Name, Item: sc.index(), Run: id, Status: cmp.Or(sr.Status, StatusCanceled)})
		}
	case ir.KindParallel:
		sr, err = r.parallel(ctx, sc, step)
	case ir.KindForEach:
		sr, err = r.forEach(ctx, sc, step, rendered.Items)
	default:
		err = finalError(ErrExpression, "unknown step kind %q", step.Kind)
	}
	if err != nil {
		return sr, stepError(step.Name, err)
	}
	return sr, nil
}

// charge waits until the history has room for need more bytes, and the request to Temporal for size. Temporal
// writes a request together with the events that came since the workflow task started, of which it keeps up to
// 2 MiB, and it terminates a run whose write is over 4 MiB (TestLongMessagesAndRepliesFitInAWrite,
// TestAMessageAndEventsFitInAWrite).
func (r *runner) charge(ctx workflow.Context, step string, size, need int) error {
	for {
		if err := r.admit(ctx, step, need); err != nil {
			return err
		}
		n := r.meter(ctx)
		if r.sent == 0 || r.sent+size <= maxRequest {
			r.sent += size
			return nil
		}
		if err := r.pause(ctx, n); err != nil {
			return err
		}
	}
}

// meter starts sent again in a new workflow task, and returns the history's length, which grows only
// between two of them (TestARenderThatEndsInALaterTaskFitsInAWrite).
func (r *runner) meter(ctx workflow.Context) int {
	n := workflow.GetInfo(ctx).GetCurrentHistoryLength()
	if r.sentIn != n {
		r.sentIn, r.sent = n, r.rendering
	}
	return n
}

// renders counts a render of up to size bytes until the function it returns runs. The render can end in a
// later workflow task, which then sends it.
func (r *runner) renders(ctx workflow.Context, size int) (done func()) {
	r.rendering += size
	return func() {
		r.meter(ctx)
		r.rendering -= size
	}
}

// pause ends the request to Temporal with a timer, unless another step has since the history had n events.
func (r *runner) pause(ctx workflow.Context, n int) error {
	if err := r.pausing.Lock(ctx); err != nil {
		return err
	}
	defer r.pausing.Unlock()
	if workflow.GetInfo(ctx).GetCurrentHistoryLength() != n {
		return nil
	}
	err := workflow.Sleep(ctx, time.Millisecond)
	if err == nil && r.sentIn == n {
		// The history of the SDK's test environment doesn't grow.
		r.sent = r.rendering
	}
	return err
}

// startAgent starts in's turn of an agent as the child workflow id, once the history has room for the
// message and a reply. The caller takes the reply off promised when the turn ends.
func (r *runner) startAgent(ctx workflow.Context, id string, in AgentStepInput) (workflow.ChildWorkflowFuture, error) {
	size := r.stored(encodedSize(in))
	if err := r.charge(ctx, in.Step, size, size+MaxReplyBytes); err != nil {
		return nil, err
	}
	r.promised += MaxReplyBytes
	return workflow.ExecuteChildWorkflow(workflow.WithWorkflowID(childTurn(ctx), id), AgentStepWorkflowName, in), nil
}

// record counts how a step ended and traces a failure. It returns the status it counted.
func (r *runner) record(ctx workflow.Context, sc *scope, step ir.Step, began time.Time, sr StepResult, err error) string {
	status, failure := stepStatus(sr, err), stepFailure(sr, err)
	r.countStep(ctx, step, status, failure)
	if failure != "" {
		r.traceStep(ctx, codes.Error, "step failed", step.Name, sc.visit, began, failure)
	}
	return status
}

func (r *runner) countStep(ctx workflow.Context, step ir.Step, status, failure string) {
	count(ctx, "kw_steps_total", map[string]string{
		"namespace": r.in.Definition.Namespace, "workflow": r.in.Definition.Name, "step": step.Name, "kind": string(step.Kind),
		"status": status, "failure_type": failure,
	})
}

// stepFailure is the type of the failure that ended a step, or "". A step that let the run go
// on after its failure has one too.
func stepFailure(sr StepResult, err error) string {
	switch {
	case temporal.IsCanceledError(err):
		return ""
	case err != nil:
		return failureType(err)
	case sr.Status == StatusFailed || sr.Status == StatusTimedOut:
		called, _ := sr.Output["failure"].(map[string]any)
		kind, _ := called["type"].(string)
		return knownFailure(cmp.Or(kind, ErrTimedOut))
	}
	return ""
}

// stepStatus is how kw_steps_total records a step's end.
func stepStatus(sr StepResult, err error) string {
	switch {
	case err == nil:
		return string(sr.Status)
	case temporal.IsCanceledError(err):
		return "canceled"
	}
	return cmp.Or(failures[ErrorType(err)].status, "failed")
}

// stepError names the failed step while keeping the error's type visible at the top of
// the run's failure. A plain wrap would hide it behind a generic retryable error, and
// would turn a cancelled run into a failed one.
func stepError(step string, err error) error {
	if temporal.IsCanceledError(err) {
		return err
	}
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf("step %s failed", step), cmp.Or(ErrorType(err), ErrStepFailed), err)
}

// stepNamed matches the failures stepError and a step's render error write.
var stepNamed = regexp.MustCompile(`^step ([a-zA-Z][a-zA-Z0-9_]*)(?: failed$|: )`)

// FailedStep is the innermost step a run's failure names, or "" when it names none. A step
// inside a forEach fails the forEach too, and the inner one is where to look.
func FailedStep(f *failurepb.Failure) string {
	step := ""
	for ; f != nil; f = f.GetCause() {
		if m := stepNamed.FindStringSubmatch(f.GetMessage()); m != nil {
			step = m[1]
		}
	}
	return step
}

func (r *runner) agent(ctx workflow.Context, sc *scope, step ir.Step, rendered renderedStep) (StepResult, error) {
	input := AgentStepInput{
		Namespace:         r.in.Definition.Namespace,
		Workflow:          r.in.Definition.Name,
		Step:              step.Name,
		Agent:             step.Agent.Agent,
		Message:           rendered.Message,
		Data:              rendered.Data,
		Policy:            step.Agent.Policy,
		Starter:           r.in.Starter,
		Timeout:           step.Timeout,
		Item:              sc.index(),
		SessionIdleBudget: r.in.Definition.SessionIdleBudget,
		FailOnMissing:     step.Agent.FailOnMissing,
		Run:               r.id,
		Visit:             sc.visit,
		Watcher:           r.opener(),
	}
	if s, ok := sc.sessions[step.Agent.ContinueFrom]; ok {
		input.ContextID, input.Tenant = s.contextID, s.tenant
	}
	if ask := step.Agent.AskFirst; ask != nil {
		descriptions, s := r.in.Definition.Descriptions(), sc.sessions[ask.Step]
		input.Description = descriptions[step.Name]
		input.AskFirst = &Colleague{Step: ask.Step, Description: descriptions[ask.Step], Agent: s.agent, ContextID: s.contextID, Tenant: s.tenant, Timeout: ask.Timeout}
	}
	if step.MaxAttempts < 1 {
		return StepResult{}, finalError(ErrExpression, "maxAttempts is %d, must be at least 1", step.MaxAttempts)
	}
	if strings.TrimSpace(input.Message) == "" {
		return StepResult{}, finalError(ErrExpression, "the message is blank, so the agent has no prompt")
	}
	// What the agent says to a message that it owes an answer adds to the result that the step had.
	var had map[string]any
	if r.owes == step.Name && r.messages.owed() {
		had = sc.steps[step.Name].Output
	}
	// The step still runs while its report is evaluated (TestAReportWaitsForNoMessage).
	defer func() { r.now.messagesUntil = time.Time{} }()
	var left *leftTurn
	takes := r.takes(step.Name)
	for attempt := 1; ; attempt++ {
		// Each attempt is a new child with a new messageId, and a retry opens a new session
		// (TestARetriedContinuationOpensANewSession).
		if attempt > 1 {
			input.ContextID, input.Tenant = "", false
		}
		input.Attempt, input.Turn = attempt, 0
		id, began := fmt.Sprintf("%s/a%d", r.childID(sc, step.Name), attempt), workflow.Now(ctx)
		var res AgentStepResult
		var deadline time.Time
		var err error
		if err = r.endLeft(ctx, left); err == nil {
			if takes {
				input.Data = r.takeMessages(ctx, input.Data)
			}
			deadline = workflow.Now(ctx).Add(input.Timeout)
			// Nothing says which agent of a fan-out a message is for, so there it waits for the next to
			// start (TestAMessageDuringAFanOutWaitsForTheNextAgentStep).
			if takes && sc == r.top {
				r.now.messagesUntil = deadline.Add(-margin(input.Timeout))
			}
			res, left, err = r.turn(ctx, id, &input)
		}
		output, answers := agentOutput(res), 0
		var said *AgentStepResult
		if err == nil && had != nil {
			output, said, err = had, &res, r.adds(had, res)
		}
		if err == nil {
			if step.Agent.ContinueFrom != "" {
				output["continued"] = input.ContextID != "" && res.ContextID == input.ContextID
			}
			sc.sessions[step.Name] = session{agent: input.Agent, contextID: res.ContextID, tenant: res.Tenant}
			var stopped error
			if input.Data[ir.MessagesKey] != nil && strings.TrimSpace(res.Text) == "" {
				// An agent that only acts would act twice if it got its messages again
				// (TestABlankFirstReplyLeavesTheMessagesForTheNextAgent).
				r.returnMessages(input.Data)
			} else if takes && sc == r.top {
				if taken, _ := input.Data[ir.MessagesKey].([]QueuedMessage); had != nil && len(taken) > 0 {
					answers = taken[len(taken)-1].number
				}
				if answers > 0 && len(r.messages.queued) > 0 {
					// The turns that follow change the step's result.
					r.answer(ctx, sc, step, output, res, answers)
					answers = 0
				}
				input.ContextID, input.Tenant, input.DeadlineAt, input.Asked = res.ContextID, res.Tenant, deadline, res.Asked
				stopped = r.messageTurns(ctx, sc, step, id, input, output)
			}
			if sc.item != nil {
				// No message comes in here, and a Workflow often gives a forEach's items to an agent whole.
				delete(output, "replies")
			} else if stopped != nil || takes && len(r.messages.queued) > 0 {
				// A verdict from before a message that got no answer isn't the last one
				// (TestAnApprovalDoesNotOutliveAnUnansweredMessage).
				output["replies"] = append(output["replies"].([]map[string]any), silent())
			}
			if stopped != nil {
				return StepResult{Output: output}, stopped
			}
			return StepResult{Status: StatusSucceeded, Output: output, said: said, answers: answers}, nil
		}
		if !r.stopping() {
			r.returnMessages(input.Data)
		}
		input.Data = rendered.Data
		if attempt == step.MaxAttempts || temporal.IsCanceledError(err) || !retryable(err) {
			if !r.answering || temporal.IsCanceledError(err) {
				return StepResult{}, err
			}
			workflow.GetLogger(ctx).Warn("an agent could not answer a message that sent the run back, so its step keeps the result it had",
				"step", step.Name, "attempt", attempt, "error", err)
			r.traceStep(ctx, codes.Error, "messages not handled", step.Name, sc.visit, began, failureType(err))
			// The next step's agent must not work beside this one (TestAFailedAnswerEndsItsTask).
			if err := r.endLeft(ctx, left); err != nil {
				return StepResult{}, err
			}
			// The agent may have changed something before it failed, and its last reply doesn't say what
			// (TestAQuestionGoesPastWhatSawTheCommit).
			had["replies"] = append(had["replies"].([]map[string]any), silent())
			return StepResult{Status: StatusSucceeded, Output: had, said: &AgentStepResult{}}, nil
		}
		if err := r.waitToRetry(ctx, sc, step, id, attempt, err); err != nil {
			return StepResult{}, err
		}
	}
}

// waitToRetry waits after attempt, whose child workflow is id, failed with err. It returns nil when
// the next attempt can start. It returns err at once when none could start before the fan-out or the
// called run that the step is in times out (TestAWaitThatNoAttemptCanFollowEndsTheStep), and a
// cancel ends the wait (TestACancelEndsTheWaitForTheNextAttempt).
func (r *runner) waitToRetry(ctx workflow.Context, sc *scope, step ir.Step, id string, attempt int, err error) error {
	began, delay, failure := workflow.Now(ctx), retryWait(id, attempt, ErrorType(err)), failureType(err)
	w := &wait{next: began.Add(delay)}
	logger := workflow.GetLogger(ctx)
	if ends := r.endsBy(sc); !ends.IsZero() && !w.next.Before(ends) {
		logger.Warn("no time is left for another attempt of an agent step", "step", step.Name, "attempt", attempt, "wait", delay, "error", err)
		return err
	}
	logger.Warn("agent step attempt failed", "step", step.Name, "attempt", attempt, "wait", delay, "error", err)
	if delay > 0 {
		r.now.messagesUntil = time.Time{}
		r.retries = append(r.retries, w)
		r.changed(false)
		err := workflow.Sleep(ctx, delay)
		r.retries = slices.DeleteFunc(r.retries, func(other *wait) bool { return other == w })
		r.changed(false)
		r.traceStep(ctx, codes.Unset, "wait to try again", step.Name, sc.visit, began, failure, attemptAttr.Int(attempt))
		if err != nil {
			return err
		}
	}
	r.countStep(ctx, step, "retried", failure)
	return nil
}

// agentOutput is a step's output when res is its agent's only reply. Expressions read it as it is,
// so it holds no type of this package.
func agentOutput(res AgentStepResult) map[string]any {
	data := jsonData(res.Text)
	return map[string]any{"text": res.Text, "data": maps.Clone(data), "replies": []map[string]any{{"text": res.Text, "data": data}}, "taskId": res.TaskID, "contextId": res.ContextID}
}

// silent is the reply of an agent that said nothing to a message.
func silent() map[string]any { return map[string]any{"text": "", "data": map[string]any{}} }

// adds puts what an agent says later into output, its step's result: a new reply in text and
// replies, and the keys that it changes in data (TestAReplyToAMessageAddsToTheResult,
// TestAnAnswerAtADecisionKeepsThePlan).
func (r *runner) adds(output map[string]any, res AgentStepResult) error {
	reply := strings.TrimSpace(res.Text)
	if reply == "" {
		return finalError(ErrAgentFailed, "the agent sent a blank reply")
	}
	replies, alone := output["replies"].([]map[string]any), agentOutput(res)
	if reply != strings.TrimSpace(replies[len(replies)-1]["text"].(string)) {
		text := strings.TrimSpace(output["text"].(string) + "\n\n" + res.Text)
		if err := r.keeps(text); err != nil {
			return err
		}
		output["text"], output["replies"] = text, append(replies, alone["replies"].([]map[string]any)...)
	}
	changed := alone["data"].(map[string]any)
	maps.DeleteFunc(changed, func(_ string, v any) bool { return v == nil || v == "" })
	maps.Copy(output["data"].(map[string]any), changed)
	output["taskId"], output["contextId"] = res.TaskID, res.ContextID
	return nil
}

// messageTurns gives an agent that has replied the messages that wait, in a turn of the same
// session, and does so again each time such a turn ends. It adds what the agent says to output, the
// step's result (TestAReplyToAMessageAddsToTheResult). A turn that fails or says nothing leaves its
// messages for the next agent step (TestAFailedTurnForMessagesKeepsTheResult). Only the run's own
// cancel and a failed turn's task that kagent doesn't end return an error, and output still holds what the
// agent said before it (TestAStopDuringATurnForMessagesKeepsTheReply).
func (r *runner) messageTurns(ctx workflow.Context, sc *scope, step ir.Step, id string, in AgentStepInput, output map[string]any) error {
	in.Message, in.FailOnMissing = messagesTurn, true
	// An accepted interrupt gets its turn, however late the turn before it ended
	// (TestAnInterruptAtTheLastMinuteGetsItsTurn).
	for len(r.messages.queued) > 0 && (r.messages.pressed || !workflow.Now(ctx).After(r.now.messagesUntil)) && ctx.Err() == nil {
		began := workflow.Now(ctx)
		in.Turn, in.Data = max(in.Turn, 1)+1, map[string]any{ir.MessagesKey: r.messages.queued}
		r.messages.queued = nil
		res, left, err := r.turn(ctx, id, &in)
		if err != nil && ctx.Err() != nil {
			return err
		}
		in.Asked += res.Asked
		taken := in.Data[ir.MessagesKey].([]QueuedMessage)
		if err == nil {
			err = r.adds(output, res)
		}
		if err != nil {
			r.returnMessages(in.Data)
			r.traceStep(ctx, codes.Error, "messages not handled", step.Name, sc.visit, began, failureType(err))
			workflow.GetLogger(ctx).Warn("a turn for messages failed, so the step keeps the result it had and the next agent step gets the messages",
				"step", step.Name, "turn", in.Turn, "messages", len(taken), "error", err)
			// The next step's agent must not work beside this one (TestAFailedTurnForMessagesEndsItsTask).
			if err := r.endLeft(ctx, left); err != nil {
				return err
			}
			break
		}
		r.answer(ctx, sc, step, output, res, taken[len(taken)-1].number)
	}
	return nil
}

// answer is step's report on res alone. When res replies to messages, up to the one with number, it is a MessageReport
// for the people who wrote them, also of a step that conversation.checklist leaves out. A report that says the same of
// a blank reply isn't about what the agent said, so it is none (TestTheReportOnAReplyToAMessage).
func (r *runner) answer(ctx workflow.Context, sc *scope, step ir.Step, output map[string]any, res AgentStepResult, number int) string {
	out, ok := r.reportOn(ctx, sc, step, output, res)
	if number == 0 || out == "" {
		return out
	}
	if ok {
		res.Text = ""
		if blank, _ := r.reportOn(ctx, sc, step, output, res); blank == out {
			return out
		}
	}
	r.changed(true)
	r.messageReports = latest(r.messageReports, MessageReport{Step: step.Name, Number: number, At: workflow.Now(ctx), Report: out}, maxMessageReports)
	return out
}

// reportOn is step's report as if res were its agent's only reply, which stands in for a report with nothing to say.
// Nothing stands in for the report of a step that conversation.checklist leaves out
// (TestTheAPIShowsNoReplyOfAnUnlistedStep). output is the step's whole result, and ok says that the report evaluated.
func (r *runner) reportOn(ctx workflow.Context, sc *scope, step ir.Step, output map[string]any, res AgentStepResult) (text string, ok bool) {
	whole := sc.steps[step.Name]
	defer func() { sc.steps[step.Name] = whole }()
	alone := maps.Clone(output)
	maps.Copy(alone, agentOutput(res))
	sc.steps[step.Name] = StepResult{Status: StatusSucceeded, Output: alone, Visits: sc.visit}
	if r.row(step.Name).Unlisted {
		res.Text = ""
	}
	return r.report(ctx, step, res.Text)
}

// keeps fails a text that a message made too long for the step to keep.
func (r *runner) keeps(text string) error {
	if r.limit > 0 && len(text) > MaxReplyBytes {
		return finalError(ErrOutputTooLarge, "the agent's replies come to %d bytes, more than the %d a step keeps", len(text), MaxReplyBytes)
	}
	return nil
}

// turn runs in's turn of an agent as a child workflow of the attempt id. When an interrupt cuts the turn
// off, the agent goes on in the next one, which has all that the one before it had and the messages that
// wait. The result is that of the last turn, with the questions of all. in says which turn that was and
// what it had. A turn that failed can have left its task running.
func (r *runner) turn(ctx workflow.Context, id string, in *AgentStepInput) (AgentStepResult, *leftTurn, error) {
	next, began, asked := *in, workflow.Now(ctx), 0
	for {
		child := id
		if in.Turn > 0 {
			child = fmt.Sprintf("%s/t%d", id, in.Turn)
		}
		if in.Turn > maxMessageTurns {
			r.now.messagesUntil = time.Time{}
		}
		next.Turn, next.Data = in.Turn, in.Data
		working, err := r.startAgent(ctx, child, next)
		if err != nil {
			return AgentStepResult{}, nil, err
		}
		r.now.Agents++
		r.working, r.messages.pressed = working, false
		var res AgentStepResult
		err = r.working.Get(ctx, &res)
		r.now.Agents--
		r.promised -= MaxReplyBytes
		r.answered(ctx, next, res.Answered)
		asked += res.Asked
		res.Asked = asked
		if r.messages.pressed {
			outcome := "too_late"
			if res.Interrupted {
				outcome = "interrupted"
			}
			count(ctx, "kw_agent_interrupts_total", map[string]string{"namespace": in.Namespace, "agent": in.Agent, "outcome": outcome})
			workflow.GetLogger(ctx).Info("a person interrupted an agent", "step", in.Step, "child", child, "outcome", outcome)
		}
		if err != nil || !res.Interrupted {
			return res, leftBy(child, next, err), err
		}
		in.Turn, in.Data = max(in.Turn, 1)+1, r.takeMessages(ctx, in.Data)
		next.Message = interruptedTurn + in.Message
		next.ContextID, next.Tenant, next.Asked = res.ContextID, res.Tenant, in.Asked+asked
		if next.DeadlineAt.IsZero() {
			next.DeadlineAt = began.Add(in.Timeout)
		}
	}
}

// childTurn is ctx for an agent's child workflow.
func childTurn(ctx workflow.Context) workflow.Context {
	return workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		// Wait for the child's cleanup, or the run could close with an agent task running.
		WaitForCancellation: true,
	})
}

// retryable is whether a step with attempts left tries again after err. An error whose type isn't in
// failures, such as a transport error, tries again unless it is marked non-retryable
// (TestAnUnlistedFailureTriesAgain).
func retryable(err error) bool {
	if f, listed := failures[ErrorType(err)]; listed {
		return f.retry
	}
	app, ok := errors.AsType[*temporal.ApplicationError](err)
	return !ok || !app.NonRetryable()
}

// retryWaits are how long a step waits after its first failed attempt, its second, and so on. The
// last one is for all later attempts too.
var retryWaits = []time.Duration{10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute}

// retryWait is how long a step waits after attempt, whose child workflow is id, failed with kind. It
// takes up to a quarter off, so that runs that fail together don't all come back together. How much
// goes by id, so a replay waits as long.
func retryWait(id string, attempt int, kind string) time.Duration {
	if failures[kind].atOnce {
		return 0
	}
	sum := sha256.Sum256([]byte(id))
	wait := retryWaits[min(attempt, len(retryWaits))-1]
	return (wait - wait/4*time.Duration(binary.BigEndian.Uint16(sum[:]))/math.MaxUint16).Round(time.Millisecond)
}

// maxRetryWaits is the longest that a step with attempts waits between them, all together.
func maxRetryWaits(attempts int) time.Duration {
	var all time.Duration
	for i, wait := range retryWaits {
		if i >= attempts-1 {
			return all
		}
		all += wait
	}
	return all + time.Duration(attempts-1-len(retryWaits))*retryWaits[len(retryWaits)-1]
}

// endsBy is when the fan-out that sc is in, or the step that called the run, times out, whichever is
// first. It is zero when neither is there.
func (r *runner) endsBy(sc *scope) time.Time {
	if sc.deadline.IsZero() || !r.deadline.IsZero() && r.deadline.Before(sc.deadline) {
		return r.deadline
	}
	return sc.deadline
}

func (r *runner) approval(ctx workflow.Context, sc *scope, step ir.Step, rendered renderedStep) (StepResult, error) {
	policy := step.Approval.Policy
	task := TaskInput{
		Namespace: r.in.Definition.Namespace,
		Workflow:  r.in.Definition.Name,
		Step:      step.Name,
		Kind:      KindApproval,
		Title:     rendered.Title,
		Body:      rendered.Body,
		Policy:    policy,
		Deadline:  minPositive(policy.Deadline, step.Timeout),
		Starter:   r.in.Starter,
		Item:      sc.index(),
	}
	if sc == r.top {
		task.DiscussWith = r.messagesTo(step.Name)
		task.Body = r.documentBody(task.Body)
		if doc, v, ok := r.documentOf(r.receiver); ok && v.Number > 0 {
			task.Document = &TaskDocument{Step: r.receiver, Name: doc.Name, Version: v.Number}
		}
	}
	// A visit that a message's answer leads back to is the visit that the message ended, if its task says the same
	// (TestAMessageAtAnApprovalOpensItAgainForTheSameText, TestAReplyThatChangesOnlyTheTitleOpensANewTask).
	visit, text := sc.visit, taskText(task)
	if again := r.reopens; again != nil && again.text == text {
		visit, sc.visit = again.visit, again.visit
		r.free[step.Name]--
	}
	opts := workflow.ChildWorkflowOptions{
		WorkflowID:          r.childIDAt(sc, step.Name, visit) + "/h",
		ParentClosePolicy:   enumspb.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		WaitForCancellation: true,
	}
	// The task's input and its memo have the title and the body.
	size := 2 * r.stored(len(task.Title)+len(task.Body))
	if err := r.charge(ctx, step.Name, size, size); err != nil {
		return StepResult{}, err
	}
	execute := executeHumanTask
	if task.DiscussWith != "" {
		execute = r.discuss
	}
	d, err := execute(ctx, opts, task, r.taskChanged())
	if err != nil {
		return StepResult{}, err
	}
	r.decided(opts.WorkflowID, step.Name, d)
	if d.TimedOut && (policy.FailOnDeadline || !step.Approval.ContinueOnReject) {
		return StepResult{}, finalError(ErrHumanDeadline, "no decision before the deadline")
	}
	status := StatusSucceeded
	switch {
	case d.Replied:
		status = StatusReplied
	case !d.Approved:
		if !step.Approval.ContinueOnReject {
			return StepResult{}, finalError(ErrRejected, "rejected by %s", d.Responder)
		}
		status = StatusRejected
	}
	result := StepResult{Status: status, Output: approvalOutput(d)}
	// Without a document the text can say the same while the work behind it changed, so the approval doesn't open again
	// under its ID (TestWithoutADocumentAMessageOpensANewTask).
	if task.Document != nil {
		result.asked = &askedVisit{step.Name, visit, text}
	}
	return result, nil
}

// taskText is all that a person reads in a task. A task ID has one text.
func taskText(t TaskInput) string {
	doc := ""
	if t.Document != nil {
		doc = fmt.Sprintf("%s\x00%d", t.Document.Name, t.Document.Version)
	}
	sum := sha256.Sum256([]byte(strings.Join([]string{t.Title, t.Body, doc, t.DiscussWith}, "\x00")))
	return string(sum[:])
}

func approvalOutput(d Decision) map[string]any {
	return map[string]any{
		"approved":  d.Approved,
		"responder": d.Responder,
		"reason":    d.Reason,
		"timedOut":  d.TimedOut,
	}
}

// discuss runs an approval that a message to the run ends, so an agent can answer it. A
// message that already waits, and ended no other, ends it before a task opens, because no agent has
// read it. The task picks between a decision and a message that arrive together, and its answer stands
// (TestAMessageRacesADecision).
func (r *runner) discuss(ctx workflow.Context, opts workflow.ChildWorkflowOptions, in TaskInput, changed func(workflow.Context)) (Decision, error) {
	if m := r.messages.undiscussed(); m != nil {
		return Decision{Responder: m.From, Replied: true}, nil
	}
	task, err := startHumanTask(ctx, opts, in, changed)
	if err != nil {
		return Decision{}, err
	}
	if workflow.Await(ctx, func() bool { return task.IsReady() || r.messages.undiscussed() != nil }) == nil && !task.IsReady() {
		m := r.messages.undiscussed()
		if err := task.SignalChildWorkflow(ctx, RepliedSignal, Message{From: m.From, Via: m.Via}).Get(ctx, nil); err != nil {
			workflow.GetLogger(ctx).Info("a reply did not reach its approval", "task", opts.WorkflowID, "error", err)
		}
	}
	var d Decision
	err = task.Get(ctx, &d)
	return d, err
}

func minPositive(values ...time.Duration) time.Duration {
	var out time.Duration
	for _, v := range values {
		if v > 0 && (out == 0 || v < out) {
			out = v
		}
	}
	return out
}
