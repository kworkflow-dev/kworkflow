package thread

import (
	"context"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const (
	// chooseFor is how long the opener tries to open a channel that the bridge can't open yet.
	chooseFor = 5 * time.Minute
	// rereadAfter is when a channel's thread reads the channel once more. The bridge drops a channel's messages for a
	// while after the server said that nobody has the channel, and the server can take a while to say so.
	rereadAfter = 10 * time.Second
	// openingKey is in Told once the thread said that it opens a channel, and goneKey once it said that it lost it.
	openingKey = "opening"
	goneKey    = "gone"

	opening  = "I'm opening a channel for this."
	fellBack = "I couldn't open a channel, so I'm working here."
)

// Choice is where the opener of a run decided that the run shows, or no place, and whether the opener is over.
type Choice struct {
	At     chat.Place
	Closed bool
}

// Chosen is what the opener of run decided. An opener that isn't there may not have begun, so it counts as open.
func (s Threads) Chosen(ctx context.Context, run string) (c Choice, err error) {
	d, err := s.describe(ctx, engine.OpenerID(run))
	if d == nil || err != nil {
		return c, err
	}
	_ = d.GetMemoValue(threadMemo, &c.At)
	c.Closed = d.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	return c, nil
}

// Chosen is Threads.Chosen.
func (a *Activities) Chosen(ctx context.Context, run string) (Choice, error) {
	return a.Threads.Chosen(ctx, run)
}

// OpenChannel opens a channel for the run of c through the bridge of c.Place.
func (a *Activities) OpenChannel(ctx context.Context, c Call[chat.OpenCall]) (chat.Opened, error) {
	out, ok := do(ctx, a, "open channel", c, (*chat.Client).OpenChannel)
	if !ok {
		out.Result = noBridge
	}
	return out, nil
}

// choose decides where the run shows before anybody hears of it: in a channel of its own when its Workflow asks
// for one, somebody asked for it in a thread, and the bridge opens one within chooseFor, or else at Place.
func (o *opener) choose(ctx workflow.Context) error {
	var a *Activities
	if o.in.Choosing.IsZero() {
		o.in.Choosing = workflow.Now(ctx)
	}
	for every := clickWait; ; every = min(2*every, time.Minute) {
		if workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
			return workflow.NewContinueAsNewError(ctx, OpenerName, o.in)
		}
		run, err := o.read(ctx)
		late := !workflow.Now(ctx).Before(o.in.Choosing.Add(chooseFor))
		switch {
		case err != nil || o.lost:
			return err
		case run == nil && late:
			// A run that the opener can't read for chooseFor shows in the thread (TestAnOpenerThatCantReadItsRun).
			o.fallBack(ctx, chat.Unavailable)
			return nil
		case run == nil || loads(*run, workflow.Now(ctx)):
			if _, err := o.wait(ctx, loadEvery); err != nil {
				return err
			}
			continue
		case !wantsChannel(*run):
			o.in.At = o.in.Place
			return nil
		}
		call := Call[chat.OpenCall]{Place: o.in.Place, Call: chat.OpenCall{Home: o.in.Place, Run: o.in.Run, Title: titleOf(*run)}}
		var out chat.Opened
		if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, once), a.OpenChannel, call).Get(ctx, &out); err != nil {
			out.Result = lostAnswer
		}
		switch {
		case out.Outcome == chat.Done && out.Place.Channel != "":
			o.in.At = out.Place
			o.in.At.Home = chat.Home{Channel: o.in.Place.Channel, Message: o.in.Place.Thread}
			return nil
		case out.Outcome == chat.Refused || !workflow.Now(ctx).Before(o.in.Choosing.Add(chooseFor)):
			o.fallBack(ctx, out.Reason)
			return nil
		}
		if err := workflow.Sleep(ctx, every); err != nil {
			return err
		}
	}
}

// fallBack keeps the run in the thread where somebody asked for it, because it gets no channel for why.
func (o *opener) fallBack(ctx workflow.Context, why chat.Reason) {
	o.in.At = o.in.Place
	giveUp(ctx, o.in.Place, lostChannel, why, "", "")
}

// wantsChannel says that run shows in a channel of its own: its Workflow wants that, somebody asked for the run in a
// thread, and the run isn't over.
func wantsChannel(run inbox.RunDetail) bool {
	return run.Place == ir.PlaceChannel && run.Thread != "" && run.Close == nil
}

// homeOf is the thread in which somebody asked for the run that the channel's thread at p shows.
func homeOf(p chat.Place) chat.Place {
	return chat.Place{Service: p.Service, Workspace: p.Workspace, Channel: p.Home.Channel, Thread: p.Home.Message}
}

// known says that the thread knows where its run shows.
func (t *thread) known() bool { return t.At.Service != "" }

// moved says that the run shows elsewhere, so that the thread only points there and tells how the run ended.
func (t *thread) moved() bool {
	return t.known() && (t.At.Channel != t.in.Place.Channel || t.At.Thread != t.in.Place.Thread)
}

// opening says that the thread waits for the opener to decide where the run shows.
func (t *thread) opening() bool {
	return !t.known() && t.run != nil && t.run.Place == ir.PlaceChannel
}

// holds says that q waits until the thread knows where the run shows, because its run may take it or point its
// writer elsewhere. Only a thread in which somebody asked for the run can lose it to a channel. About is set exactly
// then: start gives it the Work's digest once the start from this thread worked, by a card or by a mention
// (TestAnOpenerThatEndsBeforeItTells, TestACardStartsARunInAChannel).
func (t *thread) holds(q Queued) bool {
	return q.Kind == chat.Written && t.Run != "" && t.About != "" && !t.known() && t.Closed.IsZero()
}

// placed takes where s says the run shows. A lost channel stays lost (TestAChannelThatIsGone).
func (t *thread) placed(s Shows) {
	if s.Gone.Channel != "" && t.Gone.Channel == "" {
		t.Gone, t.decide = s.Gone, true
		if !t.known() {
			t.At = s.Gone
		}
	}
	if s.At.Service != "" && !t.known() {
		t.At, t.decide = s.At, true
	}
	if s.Asker != "" {
		t.Asker = s.Asker
	}
}

// settleAt notes where a run shows that was read, when it can't be anywhere else: its Workflow wants no channel. The
// Workflow's name and place come with its definition, so a run with a name keeps its place. A thread in which somebody
// asked for a run without one leaves the rest to the opener, whose clock alone says when such a run wants no channel
// (TestAWorkflowThatLoadsLate).
func (t *thread) settleAt(now time.Time) {
	loaded := t.run != nil && (t.run.Workflow != "" || t.About == "" && !loads(*t.run, now))
	if !t.known() && loaded && t.run.Place != ir.PlaceChannel {
		t.At = t.in.Place
	}
}

// askOpener looks at what the opener decided while the thread waits for it. An opener that ended without deciding
// decides nothing any more, so the run shows here. A channel hears of its run again, in case the opener ended before
// it told that (TestAnOpenerThatEndsBeforeItTells).
func (t *thread) askOpener(ctx workflow.Context) {
	var a *Activities
	var c Choice
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, retried), a.Chosen, t.Run).Get(ctx, &c); err != nil {
		workflow.GetLogger(ctx).Warn("a thread can't look at its run's opener", "run", t.Run, "error", err)
		return
	}
	switch {
	case c.At.Service != "" && c.At != t.in.Place:
		call := Call[Shows]{Place: c.At, Call: Shows{Run: t.Run, At: c.At, Asker: t.asker}}
		if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: sendFor}), a.ShowRun, call).Get(ctx, nil); err != nil {
			workflow.GetLogger(ctx).Warn("a thread can't tell its run's channel", "run", t.Run, "error", err)
			return
		}
		t.placed(Shows{At: c.At})
	case c.At.Service != "" || c.Closed:
		t.placed(Shows{At: t.in.Place})
	}
}

// workingIn says that the run shows in the channel at.
func workingIn(at chat.Place) line {
	return line{raw("I'm working on this in "), {Link: &chat.Link{Place: at}}, raw(".")}
}

// pointTo leads a person to the channel at. gone says that the bot can't write there any more.
func pointTo(at chat.Place, gone bool) line {
	l := workingIn(at)
	if gone {
		return append(l, raw(" Answer in the inbox."))
	}
	return append(l, raw(" Write to me there."))
}

// sayMoved is what a thread whose run shows elsewhere says: where, that it lost that place, and how the run ended.
func (t *thread) sayMoved(ctx workflow.Context, run inbox.RunDetail) {
	there := chat.Post{Key: firstKey, Run: t.Run, Parts: []chat.Part{{Line: workingIn(t.At)}}}
	if !t.Told[firstKey] {
		t.queue(ctx, post{Post: there}, t.cause)
	} else if t.First != "" {
		t.want(ctx, t.First, there, t.cause)
	}
	// Nothing of the channel comes after the ending (TestAChannelThatIsGone).
	if t.Gone.Channel != "" && !t.over() {
		t.queue(ctx, linePost(goneKey, line{raw("I can't write in "), {Link: &chat.Link{Place: t.Gone}}, raw(" any more. Answer in the inbox.")}), t.cause)
	}
	if run.Close != nil && !t.over() {
		t.queue(ctx, closingPost(run, ending(run, t.Rejecters, t.Stopper), t.Told), t.cause)
	}
}

// lostChannel tells home that the bot can't write in this channel, when the chat service refused a post for access.
func (t *thread) lostChannel(ctx workflow.Context, r chat.Result) {
	if r.Outcome == chat.Refused && r.Reason == chat.Access {
		t.tellGone(ctx)
	}
}

// tellGone tells the thread where somebody asked for the run, once, that the bot can't write in this channel. Once the
// thread read that the run ended it tells nothing, before the ending is posted and after, as when the bot archives
// the channel itself (TestAnArchivedChannel).
func (t *thread) tellGone(ctx workflow.Context) {
	if !t.in.Place.Whole() || t.in.Place.Home.Channel == "" || t.Run == "" || t.Told[goneKey] || !t.Closed.IsZero() {
		return
	}
	var a *Activities
	call := Call[Shows]{Place: homeOf(t.in.Place), Call: Shows{Run: t.Run, Gone: t.in.Place}}
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: sendFor}), a.ShowRun, call).Get(ctx, nil); err != nil {
		workflow.GetLogger(ctx).Warn("a channel's thread can't tell its home that it lost the channel", "run", t.Run, "error", err)
		return
	}
	t.Told[goneKey] = true
}

// reread reads the channel again at Missed, when that is still to come.
func (t *thread) reread(ctx workflow.Context) {
	if wait := t.Missed.Sub(workflow.Now(ctx)); wait > 0 && workflow.Sleep(ctx, wait) == nil {
		t.readThread = true
	}
}
