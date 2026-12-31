package engine

import (
	"cmp"
	"fmt"
	"maps"
	"regexp"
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
		if refusal := InitiatorRefusal(in.Starter, r.Responder, r.Accounts, r.CheckedAccounts...); refusal != "" {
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
// that excludes the run's starter, or returns "" when they may. chats are the user's accounts that
// the inbox checked. When the starter has a system, a user whom nothing compares with the
// initiator is refused. A task with no system was opened before systems were recorded, and it
// refuses a user whose username or any account matches the initiator in any case.
func InitiatorRefusal(starter Starter, user string, accounts map[string]string, chats ...string) string {
	same, known := StartedBy(starter, user, accounts, chats...)
	switch {
	case same:
		return StartedThis
	case known:
		return ""
	case starter.InitiatorSystem == SystemGitHub && accounts[SystemGitHub]+accounts[GitHubIDAccount] != "":
		return fmt.Sprintf("the inbox can't tell that %s didn't start this: it has a GitHub login for one of the two people and only a GitHub ID for the other", user)
	}
	return fmt.Sprintf("the inbox knows no %s account for %s, so it can't tell they didn't start this", starter.InitiatorSystem, user)
}

// StartedBy says whether user is the run's initiator, and whether anything compares the two.
// The arguments are InitiatorRefusal's.
func StartedBy(starter Starter, user string, accounts map[string]string, chats ...string) (same, known bool) {
	if starter.InitiatorSystem == "" {
		names := append(slices.Collect(maps.Values(accounts)), user)
		return starter.Initiator != "" && slices.ContainsFunc(names, func(name string) bool { return strings.EqualFold(name, starter.Initiator) }), true
	}
	return sameAccount(starter, user, accounts, chats...)
}

// StartedThis is what a task that excludes the run's initiator tells the initiator.
const StartedThis = "You started this run, so you can't answer it, whatever name you have now."

// AccountIDs are the accounts of a person that nobody else can get later, each as system:id,
// sorted and without duplicates. They are the GitHub user ID in accounts, and chats, the chat
// accounts and sign-ins that the inbox checked. No other account in accounts is one: another person can take
// over a GitHub login or share a Kubernetes account (TestOnlyAGitHubIDAndChatAccountsNameTheStarter).
func AccountIDs(accounts map[string]string, chats ...string) []string {
	ids := slices.Clone(chats)
	if id := accounts[GitHubIDAccount]; id != "" {
		ids = append(ids, GitHubIDAccount+":"+id)
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

// GitHubIDAccount is the key of a person's numeric GitHub user ID in their accounts. Their
// login is under SystemGitHub.
const GitHubIDAccount = "githubID"

// sameAccount says whether user is the run's initiator, and whether the two can be compared at
// all. A user with one of the starter's accounts is the initiator under any name
// (TestTheStartersAccountMayNotApprove). Otherwise it compares the user's account in the
// starter's system with Initiator, a name that system verified. On GitHub two IDs that differ are
// two people, and it compares the logins in any case only when one side has no ID. In SystemInbox
// the account is the user's inbox name, and nobody has one in SystemAgent or with no system
// (TestTheInitiatorIsTheResponderWithTheirAccountInItsSystem).
func sameAccount(starter Starter, user string, accounts map[string]string, chats ...string) (same, known bool) {
	mine := AccountIDs(accounts, chats...)
	if slices.ContainsFunc(starter.InitiatorAccounts, func(a string) bool { return slices.Contains(mine, a) }) {
		return true, true
	}
	name := accounts[starter.InitiatorSystem]
	switch starter.InitiatorSystem {
	case SystemGitHub:
		hasID := func(a string) bool { return strings.HasPrefix(a, GitHubIDAccount+":") }
		if slices.ContainsFunc(starter.InitiatorAccounts, hasID) && slices.ContainsFunc(mine, hasID) {
			return false, true
		}
		known = starter.Initiator != "" && name != ""
		return known && strings.EqualFold(starter.Initiator, name), known
	case SystemInbox:
		name = user
	case SystemAgent, "":
		return false, false
	}
	return name != "" && name == starter.Initiator, name != ""
}

// Maps says whether has holds for a key that names people's accounts in system.
func Maps(system string, has func(key string) bool) bool {
	return has(system) || system == SystemGitHub && has(GitHubIDAccount)
}

var githubID = regexp.MustCompile(`^[1-9][0-9]{0,18}$`)

// GitHubID reads a GitHub user ID from decoded JSON, as a number or as text, in the form
// that the Person CRD takes. It is "" for anything else, and for a number too large for
// JSON's float64 to hold exactly.
func GitHubID(v any) string {
	if n, ok := v.(float64); ok && n < 1<<53 {
		v = strconv.FormatFloat(n, 'f', -1, 64)
	}
	if s, ok := v.(string); ok && githubID.MatchString(s) {
		return s
	}
	return ""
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
			return settle(&decision, r, workflow.Now(ctx))
		},
		workflow.UpdateHandlerOptions{Validator: func(ctx workflow.Context, r Response) error {
			// First, so a sender without the inbox's key learns nothing about the task.
			if !keys.Verify(workflow.GetInfo(ctx).WorkflowExecution, r) {
				return rejection(ErrUnsigned, "the response does not carry the inbox's signature")
			}
			if decision != nil {
				return refusalAfter(*decision)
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

// settle makes r the decision unless there is one. A concurrent update can pass validation before this one
// applies, and the first to run wins. A response after a decision that isn't its own is refused, and the
// same person's answer again gets their decision (TestASecondAnswerFromTheSamePersonCountsOnce).
func settle(decision **Decision, r Response, now time.Time) (*Decision, error) {
	if *decision == nil {
		*decision = &Decision{Responder: r.Responder, Via: r.Via, Approved: r.Approved, Answers: r.Answers, Reason: r.Reason, DecidedAt: now}
	}
	if d := **decision; d.Replied || d.TimedOut || d.Responder != r.Responder {
		return nil, refusalAfter(d)
	}
	return *decision, nil
}

// MessageFirst is what a click is told when a message ended its task first. The inbox says it for a task
// that has closed (TestAClickAfterAMessageClosedTheTask in internal/inbox).
const MessageFirst = "Your click didn't count, because I'm reading a message about this first. You can decide once I've answered."

// refusalAfter is why a response can't count after d.
func refusalAfter(d Decision) error {
	switch {
	case d.TimedOut:
		return rejection(ErrAlreadyDecided, "the deadline passed")
	case d.Replied:
		return rejection(ErrAlreadyDecided, "%s", MessageFirst)
	}
	return rejection(ErrAlreadyDecided, "already decided by %s", d.Responder)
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
