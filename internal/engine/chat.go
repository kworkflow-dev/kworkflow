package engine

import (
	"cmp"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

const (
	// OpenerWorkflowName is the workflow type of a run's opener, which finds the chat thread of the run and
	// passes the run's signals on to it.
	OpenerWorkflowName = "ChatOpener_v1"
	// RunChangedSignal tells an opener, and then the thread, that the run changed. It carries the W3C
	// traceparent of what changed it. TurnChangedSignal tells a thread that an agent ended a turn, or asked a
	// person something in it, or got the answer. Neither says what is new, because a thread may only show
	// what its readers may read.
	RunChangedSignal  = "run-changed"
	TurnChangedSignal = "turn-changed"

	// joinFor is how far apart a run's signals are at least, so that one tells of what changes together.
	joinFor = 3 * time.Second
	// joinMore is how many signals a run sends before it doubles that for its steps, and joinDoubles how
	// often it does. It then waits 6 minutes, about as long as a thread that gets no signal
	// (TestALongRunSendsFewSignals).
	joinMore    = 20
	joinDoubles = 7

	// maxThreadID is Temporal's limit on a workflow's ID.
	maxThreadID = 1000
)

// OpenerID is the workflow ID of the opener of run.
func OpenerID(run string) string { return "chat-run/" + url.PathEscape(run) }

// ChatPlace is a thread in a chat service. Thread is the ID of its first message, or "" for the channel
// itself. A place whose Thread is its Channel is a whole channel.
type ChatPlace struct {
	Service   string `json:"service"`
	Workspace string `json:"workspace"`
	Channel   string `json:"channel"`
	Thread    string `json:"thread,omitempty"`
	// Home is where the channel came from, and is empty for a thread. Only the server sets it, from the memo of the
	// whole channel's thread. A bridge's Home counts for nothing (TestABridgeCantNameAHome in intake).
	// ThreadID leaves it out.
	Home ChatHome `json:"home,omitzero"`
}

// ChatHome is the message in a channel that a run began from, which another channel was made for.
type ChatHome struct {
	Channel string `json:"channel"`
	Message string `json:"message"`
}

// WholeChannel is the whole channel that p is in.
func (p ChatPlace) WholeChannel() ChatPlace {
	return ChatPlace{Service: p.Service, Workspace: p.Workspace, Channel: p.Channel, Thread: p.Channel}
}

// Whole says that p is a whole channel.
func (p ChatPlace) Whole() bool { return p.Thread != "" && p.Thread == p.Channel }

// HomeChannel is the channel whose settings and rights count in p: its home, or else the channel itself.
func (p ChatPlace) HomeChannel() string { return cmp.Or(p.Home.Channel, p.Channel) }

// ThreadID is the workflow ID of the thread at p.
func (p ChatPlace) ThreadID() string {
	parts := []string{"chat"}
	for _, s := range []string{p.Service, p.Workspace, p.Channel, p.Thread} {
		parts = append(parts, url.PathEscape(s))
	}
	return strings.Join(parts, "/")
}

// PlaceOf is the place whose ThreadID is id.
func PlaceOf(id string) (ChatPlace, error) {
	parts := strings.Split(id, "/")
	if len(parts) != 5 || parts[0] != "chat" {
		return ChatPlace{}, fmt.Errorf("%q is no chat thread", id)
	}
	for i, part := range parts {
		s, err := url.PathUnescape(part)
		if err != nil {
			return ChatPlace{}, fmt.Errorf("%q is no chat thread: %w", id, err)
		}
		parts[i] = s
	}
	return ChatPlace{Service: parts[1], Workspace: parts[2], Channel: parts[3], Thread: parts[4]}, nil
}

// Check refuses a place that names no thread, or whose workflow ID Temporal wouldn't take.
func (p ChatPlace) Check() error {
	for _, s := range []string{p.Service, p.Workspace, p.Channel, p.Thread} {
		if s == "" || !utf8.ValidString(s) {
			return errors.New("a place needs a service, a workspace, a channel and a thread, in UTF-8")
		}
	}
	if len(p.ThreadID()) > maxThreadID {
		return fmt.Errorf("the place's names are over %d bytes", maxThreadID)
	}
	if h := p.Home; h != (ChatHome{}) && (h.Channel == "" || h.Message == "" || !utf8.ValidString(h.Channel+h.Message) || len(h.Channel+h.Message) > maxThreadID) {
		return errors.New("a place's home needs a channel and a message, in UTF-8")
	}
	return nil
}

// news is what a run has to tell its opener. The zero value tells nobody.
type news struct {
	// opener is when the opener has started, or nil without one.
	opener workflow.Future
	// due says that something changed, and soon that a person waits for it.
	due, soon bool
	sent      int
	last      time.Time
	// over says that the opener has ended.
	over bool
}

// hasThread says whether the run tells an opener what it does. A worker with chat threads decides that
// when the run starts, and the history keeps it. So no change of the worker's config changes what an open run
// issues, and a run without chat threads has nothing about them in its history
// (TestTurningChatOnOrOffLeavesOpenRunsAlone).
func hasThread(ctx workflow.Context, chat bool) bool {
	return (chat || workflow.IsReplaying(ctx)) && workflow.GetVersion(ctx, "chat-thread", workflow.DefaultVersion, 1) == 1
}

// openThread starts the run's opener, which finds out where the run shows, and tells it what changes from
// then on. Only Temporal has to work for that (TestAChatOutageChangesNothingInARun).
func (r *runner) openThread(ctx workflow.Context) {
	// A cancelled run still tells its opener.
	dctx, _ := workflow.NewDisconnectedContext(ctx)
	r.news.opener = workflow.ExecuteChildWorkflow(workflow.WithChildOptions(dctx, workflow.ChildWorkflowOptions{
		WorkflowID:            OpenerID(r.id),
		ParentClosePolicy:     enumspb.PARENT_CLOSE_POLICY_ABANDON,
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
	}), OpenerWorkflowName, struct{ Run string }{r.id}).GetChildWorkflowExecution()
	workflow.Go(dctx, r.tellNews)
	workflow.Go(ctx, func(ctx workflow.Context) {
		ctx.Done().Receive(ctx, nil)
		r.changed(true)
	})
}

// changed has the opener hear that the run changed. soon is for what a person waits for.
func (r *runner) changed(soon bool) {
	r.news.due, r.news.soon = true, r.news.soon || soon
}

// taskChanged is changed for a human task, or nil without an opener.
func (r *runner) taskChanged() func(workflow.Context) {
	if r.news.opener == nil {
		return nil
	}
	return func(workflow.Context) { r.changed(true) }
}

// opener is the workflow ID of the run's opener, or "".
func (r *runner) opener() string {
	if r.news.opener == nil {
		return ""
	}
	return OpenerID(r.id)
}

// tellNews sends a signal for what changed, at once after a quiet time, and else once the time since the
// last one is over.
func (r *runner) tellNews(ctx workflow.Context) {
	n := &r.news
	for workflow.Await(ctx, func() bool { return n.due }) == nil && !n.over {
		if wait := n.next().Sub(workflow.Now(ctx)); wait > 0 {
			soon := n.soon
			// A person's news shortens the wait, so look again.
			if ok, _ := workflow.AwaitWithTimeout(ctx, wait, func() bool { return n.soon != soon }); ok {
				continue
			}
		}
		n.due, n.soon = false, false
		n.sent, n.last = n.sent+1, workflow.Now(ctx)
		r.tellOpener(ctx)
	}
}

// next is when the next signal may go out.
func (n *news) next() time.Time {
	gap := joinFor
	if !n.soon {
		gap <<= min(n.sent/joinMore, joinDoubles)
	}
	return n.last.Add(gap)
}

// tellOpener signals the opener and waits until Temporal has the signal, also in a cancelled run
// (TestARunTellsItsThreadThatItEnded). No opener, or one that ended, is no error of the run.
func (r *runner) tellOpener(ctx workflow.Context) {
	if r.news.opener == nil || r.news.over {
		return
	}
	// Somebody who asked for the run in a thread may have started the opener first.
	_ = r.news.opener.Get(ctx, nil)
	err := workflow.SignalExternalWorkflow(ctx, OpenerID(r.id), "", RunChangedSignal, traceparent(workflowSpan(ctx).SpanContext())).Get(ctx, nil)
	if _, gone := errors.AsType[*temporal.UnknownExternalWorkflowExecutionError](err); gone {
		r.news.over = true
	} else if err != nil {
		workflow.GetLogger(ctx).Warn("could not tell the run's chat thread that the run changed", "error", err)
	}
}

// taskChanged tells the chat thread behind the turn that a task of it opened or closed. It is nil without a
// thread.
func (in AgentStepInput) taskChanged() func(workflow.Context) {
	if in.Watcher == "" {
		return nil
	}
	return func(ctx workflow.Context) {
		signal, cause := TurnChangedSignal, any(nil)
		if in.Run != "" {
			signal, cause = RunChangedSignal, traceparent(workflowSpan(ctx).SpanContext())
		}
		workflow.SignalExternalWorkflow(ctx, in.Watcher, "", signal, cause)
	}
}

// tell has the thread that turn i's message came from read the turn. It waits until Temporal has the
// signal, because the conversation may continue as new next.
func (c *conversation) tell(ctx workflow.Context, i int) {
	place := c.Turns[i].Place
	if place == nil {
		return
	}
	c.Turns[i].Place = nil
	if err := workflow.SignalExternalWorkflow(ctx, place.ThreadID(), "", TurnChangedSignal, nil).Get(ctx, nil); err != nil {
		// The thread reads its turns now and then without a signal.
		workflow.GetLogger(ctx).Info("could not tell a chat thread that a turn ended", "turn", c.Turns[i].N, "error", err)
	}
}
