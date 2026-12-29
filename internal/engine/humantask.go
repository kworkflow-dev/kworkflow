package engine

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// rejection refuses one response without deciding the task. It is a plain application
// error, not a non-retryable one: a rejected update leaves no history, and the inbox
// maps kind (ErrIneligible, ErrAlreadyDecided or ErrInvalidResponse) to an HTTP status.
func rejection(kind, format string, args ...any) error {
	return temporal.NewApplicationError(fmt.Sprintf(format, args...), kind)
}

func canRespond(in TaskInput, r Response) error {
	if r.Responder == "" {
		return rejection(ErrIneligible, "responder is required")
	}
	if in.Policy.ExcludeInitiator {
		if refusal := InitiatorRefusal(in.Initiator, in.InitiatorID, in.InitiatorSystem, r.Responder, r.Accounts); refusal != "" {
			return rejection(ErrIneligible, "%s", refusal)
		}
	}
	if slices.Contains(in.Policy.Users, r.Responder) {
		return nil
	}
	for _, g := range r.Groups {
		if slices.Contains(in.Policy.Groups, g) {
			return nil
		}
	}
	return rejection(ErrIneligible, "%s isn't one of the people who may answer this", r.Responder)
}

// InitiatorRefusal says why user, with accounts in other systems, may not answer a task
// that excludes the run's initiator, or returns "" when they may. id is the initiator's
// GitHub user ID, or "". With a system, the user's account in it decides, and a user with
// none is refused. So is one known by a GitHub ID on a run that recorded only a login. A
// task with no system was opened before systems were recorded, and it refuses a user whose
// username or any account matches the initiator in any case.
func InitiatorRefusal(initiator, id, system, user string, accounts map[string]string) string {
	known := account(system, user, accounts)
	switch {
	case isInitiator(initiator, id, system, user, accounts):
		return "whoever started this may not answer it"
	case system != "" && known == "":
		return fmt.Sprintf("the inbox knows no %s account for %s, so it can't tell they didn't start this", system, user)
	case system == SystemGitHub && id == "" && strings.Trim(known, "0123456789") == "":
		return fmt.Sprintf("the inbox knows %s by a GitHub ID, and this run recorded only a login, so it can't tell they didn't start this", user)
	}
	return ""
}

// isInitiator says whether user, with accounts in other systems, is the run's initiator:
// by their account in system, or with no system, by their username or any account.
func isInitiator(initiator, id, system, user string, accounts map[string]string) bool {
	if initiator == "" {
		return false
	}
	if system == "" {
		names := append(slices.Collect(maps.Values(accounts)), user)
		return slices.ContainsFunc(names, func(name string) bool { return strings.EqualFold(name, initiator) })
	}
	return verifiedInitiator(initiator, id, system, user, accounts)
}

// verifiedInitiator says whether user's account in system is the run's initiator, a name
// that system verified. With no system, the initiator's name came from the event, so
// nothing matches it. A GitHub account is the initiator's ID or their login in any case. It
// is compared with both, because a login can be all digits too.
func verifiedInitiator(initiator, id, system, user string, accounts map[string]string) bool {
	name := account(system, user, accounts)
	return system != "" && name != "" && (name == initiator || system == SystemGitHub && (name == id || strings.EqualFold(name, initiator)))
}

// AccountID reads an account from decoded JSON, such as an ID token's claim or a webhook's
// sender: a string without the space around it, or a whole number in digits. It is "" for
// any other value, and for a number too large for JSON's float64 to hold exactly.
func AccountID(v any) string {
	switch v := v.(type) {
	case string:
		return strings.TrimSpace(v)
	case float64:
		if v == math.Trunc(v) && v > 0 && v < 1<<53 {
			return strconv.FormatInt(int64(v), 10)
		}
	}
	return ""
}

// account is user's name in system: their inbox user name in SystemInbox, none in
// SystemAgent, and otherwise their account there, or "" when the inbox knows none.
func account(system, user string, accounts map[string]string) string {
	switch system {
	case SystemInbox:
		return user
	case SystemAgent:
		return ""
	}
	return accounts[system]
}

// initiatorUnmapped says the inbox can't tell whether a responder is the run's initiator.
// A run from before InitiatorSystem existed names its initiator with no system.
func (in TaskInput) initiatorUnmapped() bool {
	return in.InitiatorUnmapped || (in.InitiatorSystem == "" && in.Initiator != "")
}

func checkAnswers(in TaskInput, r Response) error {
	if in.Kind != KindQuestion {
		if len(r.Answers) > 0 {
			return rejection(ErrInvalidResponse, "an approval takes no answers")
		}
		return nil
	}
	if len(r.Answers) != len(in.Questions) {
		return rejection(ErrInvalidResponse, "expected %d answers, got %d", len(in.Questions), len(r.Answers))
	}
	for i, q := range in.Questions {
		values := r.Answers[i]
		if len(values) == 0 {
			return rejection(ErrInvalidResponse, "question %d has no answer", i+1)
		}
		if len(values) > 1 && !q.Multiple {
			return rejection(ErrInvalidResponse, "question %d allows one answer", i+1)
		}
		for _, v := range values {
			if v == "" {
				return rejection(ErrInvalidResponse, "question %d has an empty answer", i+1)
			}
			if len(q.Choices) > 0 && !slices.Contains(q.Choices, v) {
				return rejection(ErrInvalidResponse, "%q is not a choice for question %d", v, i+1)
			}
		}
	}
	return nil
}

var (
	// notifyOptions give up after a few tries. A failed notification leaves the task in the
	// inbox to be decided (TestAFailedNotificationStillLetsTheTaskBeDecided).
	notifyOptions = workflow.ActivityOptions{
		ScheduleToCloseTimeout: 10 * time.Minute,
		StartToCloseTimeout:    30 * time.Second,
		RetryPolicy:            &temporal.RetryPolicy{MaximumAttempts: 5},
	}
	// auditOptions keep trying, because the audit record outlives Temporal's retention.
	// They set no ScheduleToClose, which counts time in the task queue and would fail a
	// decided task when no worker runs for that long
	// (TestAuditHasNoScheduleToCloseOfItsOwn).
	auditOptions = workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{InitialInterval: time.Second, MaximumInterval: time.Minute},
	}
)

// decisionLabel is how kw_human_tasks_total records a decision.
func decisionLabel(in TaskInput, d Decision) string {
	switch {
	case d.TimedOut:
		return "timed_out"
	case d.Replied:
		return "replied"
	case in.Kind == KindQuestion:
		return "answered"
	case d.Approved:
		return "approved"
	}
	return "rejected"
}

// MaxReminders is the most reminders one task starts. At about 12 history events each, in
// testdata/human_task_reminded_v1.json, they keep the task's history under a quarter of
// Temporal's 10,240-event warning.
const MaxReminders = 200

const reminderText = "A workflow is waiting for a person to answer the human task below. Remind the people who should answer it."

func remind(ctx workflow.Context, in TaskInput, decided func() bool) {
	var a *Activities
	r := in.Policy.Remind
	id := workflow.GetInfo(ctx).WorkflowExecution.ID
	ctx = workflow.WithActivityOptions(ctx, notifyOptions)
	for n := 1; n <= MaxReminders; n++ {
		age := time.Duration(n) * r.Every
		if in.Deadline > 0 && age >= in.Deadline {
			return
		}
		if workflow.Sleep(ctx, r.Every) != nil || decided() {
			return
		}
		workflow.ExecuteActivity(ctx, a.Remind, SendOpeningInput{
			Namespace: in.Namespace,
			Agent:     r.Agent,
			MessageID: deterministicID(fmt.Sprintf("%s/remind/%d", id, n)),
			Text:      reminderText,
			Data: map[string]any{
				"task":      id,
				"namespace": in.Namespace,
				"workflow":  in.Workflow,
				"step":      in.Step,
				"kind":      in.Kind,
				"title":     in.Title,
				"age":       age.String(),
				"reminder":  n,
				"assignees": map[string]any{"users": in.Policy.Users, "groups": in.Policy.Groups},
			},
		})
	}
}

// ExecuteHumanTask starts a human task and waits for its decision.
func ExecuteHumanTask(ctx workflow.Context, opts workflow.ChildWorkflowOptions, in TaskInput) (Decision, error) {
	return executeHumanTask(ctx, opts, in, nil)
}

func executeHumanTask(ctx workflow.Context, opts workflow.ChildWorkflowOptions, in TaskInput, changed func(workflow.Context)) (Decision, error) {
	var d Decision
	task, err := startHumanTask(ctx, opts, in, changed)
	if err == nil {
		err = task.Get(ctx, &d)
	}
	return d, err
}

// startHumanTask starts a HumanTask child with its memo and search attributes. A policy that
// excludes an initiator the inbox can't map fails instead. changed, unless it is nil, hears that the task has
// started and that it is over.
func startHumanTask(ctx workflow.Context, opts workflow.ChildWorkflowOptions, in TaskInput, changed func(workflow.Context)) (workflow.ChildWorkflowFuture, error) {
	if in.Policy.ExcludeInitiator && in.initiatorUnmapped() {
		switch {
		case in.InitiatorSystem != "":
			return nil, finalError(ErrInitiatorUnmapped, "the policy excludes the run's initiator, %s user %q, but the inbox maps no one's %s account", in.InitiatorSystem, in.Initiator, in.InitiatorSystem)
		case !in.InitiatorUnmapped:
			return nil, finalError(ErrInitiatorUnmapped, "the policy excludes the run's initiator, but the run started before the gateway recorded which system an initiator is in")
		}
		return nil, finalError(ErrInitiatorUnmapped, "the policy excludes the run's initiator, but the event's source doesn't verify who sent it")
	}
	now := workflow.Now(ctx)
	if in.Deadline > 0 {
		in.DeadlineAt = now.Add(in.Deadline)
	}
	opts.Memo, opts.TypedSearchAttributes = humanTaskVisibility(in, now)
	task := workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, opts), HumanTaskWorkflowName, in)
	if changed != nil {
		workflow.Go(ctx, func(ctx workflow.Context) {
			if task.GetChildWorkflowExecution().Get(ctx, nil) == nil {
				changed(ctx)
			}
			_ = task.Get(ctx, nil)
			changed(ctx)
		})
	}
	return task, nil
}

// humanTask holds one question or approval until it is decided or its deadline passes.
// Temporal holds the decision, so a second responder gets the first's
// (TestSecondResponderGetsTheFirstDecision). Only the
// validator reads keys, and Temporal doesn't run validators on replay, so a change of keys
// can't change a replay (TestReplayRecordedHistories).
func humanTask(ctx workflow.Context, in TaskInput, keys ResponseKeys) (*Decision, error) {
	var a *Activities
	var decision *Decision
	deadlineAt := in.DeadlineAt
	if deadlineAt.IsZero() && in.Deadline > 0 {
		deadlineAt = workflow.Now(ctx).Add(in.Deadline)
	}
	err := workflow.SetUpdateHandlerWithOptions(ctx, RespondUpdate,
		func(ctx workflow.Context, r Response) (*Decision, error) {
			// A concurrent update can pass validation before this one applies. The first
			// handler to run wins, and the others see its decision rather than replacing it.
			if decision == nil {
				decision = &Decision{
					Responder: r.Responder,
					Via:       r.Via,
					Approved:  r.Approved,
					Answers:   r.Answers,
					Reason:    r.Reason,
					DecidedAt: workflow.Now(ctx),
				}
			}
			return decision, nil
		},
		workflow.UpdateHandlerOptions{Validator: func(ctx workflow.Context, r Response) error {
			// First, so a sender without the inbox's key learns nothing about the task.
			if !keys.Verify(workflow.GetInfo(ctx).WorkflowExecution, r) {
				return rejection(ErrUnsigned, "the response does not carry the inbox's signature")
			}
			if decision != nil && decision.TimedOut {
				return rejection(ErrAlreadyDecided, "the deadline passed")
			}
			if decision != nil && decision.Replied {
				return rejection(ErrAlreadyDecided, "%s replied, so this went back to the agent", decision.Responder)
			}
			if decision != nil {
				return rejection(ErrAlreadyDecided, "already decided by %s", decision.Responder)
			}
			// Temporal can deliver a response in the same workflow task as the deadline timer,
			// so the inbox's receipt time decides, not the time the worker handles it.
			if !deadlineAt.IsZero() && !cmp.Or(r.At, workflow.Now(ctx)).Before(deadlineAt) {
				return rejection(ErrAlreadyDecided, "the deadline passed")
			}
			if err := canRespond(in, r); err != nil {
				return err
			}
			return checkAnswers(in, r)
		}})
	if err != nil {
		return nil, err
	}

	if in.DiscussWith != "" {
		workflow.Go(ctx, func(ctx workflow.Context) {
			var m Message
			workflow.GetSignalChannel(ctx, RepliedSignal).Receive(ctx, &m)
			if decision == nil {
				decision = &Decision{Responder: m.From, Via: m.Via, Replied: true, DecidedAt: workflow.Now(ctx)}
			}
		})
	}

	notify := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, notifyOptions), a.Notify, in, workflow.GetInfo(ctx).WorkflowExecution.ID)

	decided := func() bool { return decision != nil }
	if in.Policy.Remind != nil {
		workflow.Go(ctx, func(ctx workflow.Context) { remind(ctx, in, decided) })
	}
	if !deadlineAt.IsZero() {
		// The SDK fires a zero timer before this workflow task's updates run and fails a
		// negative one, so a task that starts after its deadline still lets an on-time
		// response decide it.
		ok, err := workflow.AwaitWithTimeout(ctx, max(time.Millisecond, deadlineAt.Sub(workflow.Now(ctx))), decided)
		if err != nil {
			return nil, err
		}
		if !ok {
			decision = &Decision{TimedOut: true, Reason: "deadline exceeded", DecidedAt: workflow.Now(ctx)}
		}
	} else if err := workflow.Await(ctx, decided); err != nil {
		return nil, err
	}

	if err := notify.Get(ctx, nil); err != nil {
		workflow.GetLogger(ctx).Warn("notification failed", "error", err)
	}
	count(ctx, "kw_human_tasks_total", map[string]string{
		"namespace": in.Namespace, "workflow": in.Workflow, "step": in.Step, "kind": in.Kind, "decision": decisionLabel(in, *decision),
	})
	if err := audit(ctx, in, *decision); err != nil {
		return nil, err
	}
	if err := workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) }); err != nil {
		return nil, err
	}
	return decision, nil
}

// auditAfterCancel bounds how long a cancelled task waits for its audit line, so an audit
// outage can't hold it open (TestAnAuditOutageEndsACancelledTaskAfterItsBound).
const auditAfterCancel = 5 * time.Minute

// audit writes the decision's audit line. A person's decision is audited even when the
// parent cancels the task after it, because the inbox already told them it stands
// (TestADecisionCancelledBeforeAuditStands). After a cancel, it waits up to
// auditAfterCancel for the line, and the task still returns the decision.
func audit(ctx workflow.Context, in TaskInput, d Decision) error {
	var a *Activities
	if d.TimedOut {
		return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, auditOptions), a.Audit, in, d).Get(ctx, nil)
	}
	dctx, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	f := workflow.ExecuteActivity(workflow.WithActivityOptions(dctx, auditOptions), a.Audit, in, d)
	if workflow.Await(ctx, f.IsReady) == nil {
		return f.Get(ctx, nil)
	}
	if ok, _ := workflow.AwaitWithTimeout(dctx, auditAfterCancel, f.IsReady); !ok {
		workflow.GetLogger(ctx).Error("the task was cancelled before its audit line was written", "responder", d.Responder)
	} else if aerr := f.Get(dctx, nil); aerr != nil {
		workflow.GetLogger(ctx).Error("audit failed", "error", aerr)
	}
	return nil
}
