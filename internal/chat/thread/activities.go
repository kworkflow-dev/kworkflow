package thread

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

const (
	// sendFor is how long a try to post may take until the bridge no longer sends it.
	sendFor = 30 * time.Second
	// answerWait is how long after that the worker still waits for the bridge's answer.
	answerWait = 15 * time.Second
	// maxNew bounds the messages that one read of a thread returns, in bytes.
	maxNew = 512 << 10
)

var (
	// once is for what a repeat could do twice. The workflow tries again, because only it knows when a
	// try before has settled (TestALostAnswerToAPost).
	once = workflow.ActivityOptions{StartToCloseTimeout: sendFor + answerWait, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}}
	// retried is for reads, and for calls that do nothing more when they come again. Temporal's own
	// retries add no history.
	retried     = workflow.ActivityOptions{StartToCloseTimeout: sendFor + answerWait, ScheduleToCloseTimeout: slowRead, RetryPolicy: &temporal.RetryPolicy{MaximumInterval: 30 * time.Second}}
	loadOptions = workflow.ActivityOptions{StartToCloseTimeout: sendFor}
)

// Activities are the calls of a thread's workflow and of an Opener.
type Activities struct {
	// Bridges are by chat.Place.Service.
	Bridges map[string]*chat.Client
	Threads Threads
	// Tasks reads the name of a run's current step and the tasks of its agents at work, and ReadTask reads a task. Without
	// them a thread shows no work.
	Tasks    func(ctx context.Context, run string) (engine.AgentWork, error)
	ReadTask func(context.Context, engine.AgentTask) (*kagent.Task, error)
	// Pace is how fast ShowWork goes. The zero Pace is the product's.
	Pace Pace
	// Retention is how long the Temporal namespace keeps a workflow that ended.
	Retention time.Duration
}

// Register registers the workflows and their activities with w.
func Register(w worker.Registry, a *Activities) {
	registerWorkflows(w)
	w.RegisterActivity(a)
}

func registerWorkflows(w worker.WorkflowRegistry) {
	w.RegisterWorkflowWithOptions(Workflow, workflow.RegisterOptions{Name: WorkflowName})
	w.RegisterWorkflowWithOptions(Open, workflow.RegisterOptions{Name: OpenerName})
}

// Call is a call to a bridge and the trace that caused it.
type Call[T any] struct {
	Place chat.Place
	Call  T
	Cause string `json:",omitempty"`
}

// noBridge is the answer of a worker that doesn't know the place's service. An operator can change that.
var noBridge = chat.Result{Outcome: chat.Refused, Reason: chat.Access}

func do[In, Out any](ctx context.Context, a *Activities, name string, c Call[In], call func(*chat.Client, context.Context, In) Out) (out Out, ok bool) {
	bridge, ok := a.Bridges[c.Place.Service]
	if !ok {
		return out, false
	}
	ctx, span := caused(ctx, "chat thread "+name, c.Cause)
	defer span.End()
	return call(bridge, ctx, c.Call), true
}

// retry is an error that has Temporal try the call again when r leaves that open.
func retry(r chat.Result) error {
	if r.Outcome == chat.Later || r.Outcome == chat.Uncertain {
		return temporal.NewApplicationErrorWithOptions(string(r.Reason), "Again", temporal.ApplicationErrorOptions{NextRetryDelay: r.Wait})
	}
	return nil
}

func (a *Activities) PostMessage(ctx context.Context, c Call[chat.PostCall]) (chat.Posted, error) {
	out, ok := do(ctx, a, "post", c, (*chat.Client).Post)
	if !ok {
		out.Result = noBridge
	}
	return out, nil
}

func (a *Activities) ChangeMessage(ctx context.Context, c Call[chat.ChangeCall]) (chat.Result, error) {
	out, ok := do(ctx, a, "change", c, (*chat.Client).Change)
	if !ok {
		out = noBridge
	}
	return out, nil
}

func (a *Activities) TellPerson(ctx context.Context, c Call[chat.TellCall]) (chat.Result, error) {
	out, ok := do(ctx, a, "tell", c, (*chat.Client).Tell)
	if !ok {
		out = noBridge
	}
	return out, nil
}

func (a *Activities) ReadTurns(ctx context.Context, c Call[chat.TurnsCall]) (chat.Turns, error) {
	out, ok := do(ctx, a, "read turns", c, (*chat.Client).ReadTurns)
	if !ok {
		out.Result = noBridge
	}
	return out, retry(out.Result)
}

// RunCall reads Run. Digest is that of the last read, whose content a read that finds the same leaves out.
type RunCall struct {
	Run    string
	Digest string `json:",omitempty"`
}

// RunSeen is what a read of a run found.
type RunSeen struct {
	chat.Result
	// Place is where the run shows, for a call without one.
	Place  chat.Place       `json:"place,omitzero"`
	Run    *inbox.RunDetail `json:"run,omitempty"`
	Digest string           `json:"digest,omitempty"`
	Asker  string           `json:"asker,omitempty"`
}

// ReadRun reads a run through the bridge of c.Place. Without a place, it asks each bridge whether it shows
// the run, because only a bridge's config says so.
func (a *Activities) ReadRun(ctx context.Context, c Call[RunCall]) (RunSeen, error) {
	if c.Place.Service != "" {
		return a.readRun(ctx, c)
	}
	none := RunSeen{Outcome: chat.Refused, Reason: chat.NotShown}
	for _, c.Place.Service = range slices.Sorted(maps.Keys(a.Bridges)) {
		if seen, err := a.readRun(ctx, c); err != nil || seen.Reason != chat.NotShown {
			return seen, err
		}
	}
	return none, nil
}

func (a *Activities) readRun(ctx context.Context, c Call[RunCall]) (RunSeen, error) {
	out, ok := do(ctx, a, "read run", c, func(b *chat.Client, ctx context.Context, call RunCall) chat.RunRead {
		return b.ReadRun(ctx, chat.RunCall{Run: call.Run})
	})
	if !ok {
		out.Result = noBridge
	}
	if out.Outcome != chat.Done {
		return RunSeen{Result: out.Result}, retry(out.Result)
	}
	seen := RunSeen{Result: out.Result, Digest: digestOf(out.Run), Asker: out.Asker}
	if c.Place.Channel == "" {
		seen.Place = out.Place
	}
	if seen.Digest != c.Call.Digest {
		seen.Run = &out.Run
	}
	return seen, nil
}

func digestOf(v any) string {
	b, _ := json.Marshal(v)
	return ids.Short(string(b))
}

// ThreadCall reads what is new in a thread since Since. Known are the messages of then that the thread
// has, and it has all of before Cut. Watch are those whose deletion it wants to hear of. Asked is when
// somebody first asked the bot something, or zero when every message can be for it.
type ThreadCall struct {
	Since  time.Time `json:",omitzero"`
	Cut    time.Time `json:",omitzero"`
	Cursor string    `json:",omitempty"`
	Known  []Heard   `json:",omitempty"`
	Watch  []string  `json:",omitempty"`
	Asked  time.Time `json:",omitzero"`
}

// ThreadSeen is what a read of a thread found: messages of people that weren't known, and the ones
// watched that are gone. Root says that the thread's first message was there, Called when it was written
// if it mentions the bot, and Rootless that somebody deleted it. When the read began at the start of the
// thread, Run is the run that the bot's posts name, First the message that shows what it does now, Began
// the earliest time at which First can have been written, and Keys are those of all the bot's posts. Next
// is set when there is more.
type ThreadSeen struct {
	chat.Result
	New      []chat.Message `json:"new,omitempty"`
	Refused  []Heard        `json:"refused,omitempty"`
	Gone     []string       `json:"gone,omitempty"`
	Root     bool           `json:"root,omitempty"`
	Called   time.Time      `json:"called,omitzero"`
	Rootless bool           `json:"rootless,omitempty"`
	Run      string         `json:"run,omitempty"`
	First    string         `json:"first,omitempty"`
	Began    time.Time      `json:"began,omitzero"`
	Keys     []string       `json:"keys,omitempty"`
	Next     string         `json:"next,omitempty"`
}

func (a *Activities) ReadThread(ctx context.Context, c Call[ThreadCall]) (ThreadSeen, error) {
	known := map[string]time.Time{}
	for _, h := range c.Call.Known {
		known[h.ID] = h.Edited
	}
	seen, size := ThreadSeen{Gone: c.Call.Watch}, 0
	// What people write among themselves before somebody asks the bot something may be long. The bridge gives
	// it to an agent as context, so its text stays out of Temporal (TestWhatWasSaidBeforeStaysOutOfTheHistory).
	aside := c.Call.Since.IsZero() && c.Call.Cursor == ""
	read := chat.ReadCall{Place: c.Place, Since: c.Call.Since, Cursor: c.Call.Cursor}
	for {
		page, ok := do(ctx, a, "read thread", Call[chat.ReadCall]{Place: c.Place, Call: read, Cause: c.Cause}, (*chat.Client).ReadThread)
		if !ok {
			page.Result = noBridge
		}
		if seen.Result = page.Result; page.Outcome != chat.Done {
			seen.Gone = nil
			return seen, retry(page.Result)
		}
		for _, m := range page.Messages {
			if m.ID == c.Place.Thread {
				if seen.Root = true; m.Mention && m.Person != nil && !m.Refused {
					seen.Called = m.At
				}
			}
			if aside = aside && seen.Root && !m.Mention && m.Run == "" && m.At.Before(c.Call.Asked); aside {
				m.Text, m.Files, m.Forwarded = "", nil, false
			}
			if m.Person == nil && m.Key != "" && c.Call.Since.IsZero() && !strings.HasPrefix(m.Key, workKey) {
				seen.Keys = append(seen.Keys, m.Key)
				if m.Run != "" {
					seen.Run = m.Run
				}
				if m.Key == firstKey {
					seen.First, seen.Began = m.ID, m.At.Add(-sendFor)
				}
			}
			seen.Gone = slices.DeleteFunc(seen.Gone, func(id string) bool { return id == m.ID })
			at, ok := known[m.ID]
			switch {
			case m.Person == nil || ok && !m.Edited.After(at) || !ok && m.At.Before(c.Call.Cut):
			case m.Refused:
				seen.Refused = append(seen.Refused, Heard{ID: m.ID, At: m.At, Edited: m.Edited})
			default:
				seen.New = append(seen.New, m)
				size += sizeOf(m)
			}
		}
		// Whatever shows messages from after the first would show that one, too.
		seen.Rootless = !c.Place.Whole() && !seen.Root && len(page.Messages) > 0 && c.Call.Since.IsZero() && c.Call.Cursor == ""
		if page.Next == "" {
			return seen, nil
		}
		if read.Cursor = page.Next; size > maxNew {
			// Those that are left can have the watched ones.
			seen.Gone, seen.Next = nil, page.Next
			return seen, nil
		}
	}
}

// LoadThread returns what the execution in.Previous of the calling thread knew, or the one that it continued
// as. When Temporal has deleted it, the messages from before it ended count as taken. When nobody knows of one, those
// from longer before started than Temporal's retention do (TestAThreadWhoseRecordIsGone). Neither depends on
// when a worker calls this, because an event can wait longer than that for one (TestAnEventOlderThanTheRetention).
func (a *Activities) LoadThread(ctx context.Context, in Input, started time.Time) (State, error) {
	none := State{Cut: started.Add(-a.Retention)}
	if in.Previous == "" {
		return none, nil
	}
	var out State
	err := a.Threads.Client.GetWorkflow(ctx, activity.GetInfo(ctx).WorkflowExecution.ID, in.Previous).Get(ctx, &out)
	if _, gone := errors.AsType[*serviceerror.NotFound](err); gone {
		if in.Ended.After(none.Cut) {
			none.Cut = in.Ended
		}
		return none, nil
	}
	if e, ok := errors.AsType[*temporal.WorkflowExecutionError](err); ok {
		activity.GetLogger(ctx).Error("the last execution of a chat thread left no record", "previous", in.Previous, "error", e.Unwrap())
		return none, nil
	}
	return out, err
}

// ShowRun gives the thread at c.Place its run.
func (a *Activities) ShowRun(ctx context.Context, c Call[Shows]) error {
	return a.Threads.signal(ctx, c.Place, showSignal, c.Call)
}

// OpenRun gives run c.Call an opener for the thread at c.Place, where somebody asked for it.
func (a *Activities) OpenRun(ctx context.Context, c Call[string]) error {
	return a.Threads.Open(ctx, c.Call, c.Place)
}

// ThreadOf is the thread of run, or no place.
func (a *Activities) ThreadOf(ctx context.Context, run string) (chat.Place, error) {
	return a.Threads.ThreadOf(ctx, run)
}
