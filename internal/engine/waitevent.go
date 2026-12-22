package engine

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// waits are the run's mailbox subscriptions. A wait is known by its path: the step's name,
// or <forEach>/<index>/<step> inside a forEach. The run subscribes once to each mailbox,
// however many of its waits use that key, because a mailbox forwards its whole buffer to
// each new subscriber and each later event to each. Every forward arrives on one signal
// channel and waits there until a waiting step moves it into its mailbox's feed, which
// every wait on that key reads. waiting counts the waits in progress, which share the
// run's wait search attributes.
type waits struct {
	signals workflow.ReceiveChannel
	feeds   map[MailboxKey]*feed
	subs    map[string]*cursor
	waiting int
	// consumed holds, for each wait's site in a graph run, the IDs of the events its visits
	// ended on. A wait never takes an event an earlier visit of it took, whether the event
	// is forwarded again or already in a feed it joins (TestARevisitedWaitTakesANewEvent,
	// TestRevisitedWaitsOnAnotherWaitsFeedTakeANewEvent). Other waits can take it
	// (TestTwoWaitsInAParallelStageTakeTheSameEvent, TestWaitsInTwoStagesTakeTheSameEvent).
	// It is nil in a linear run.
	consumed map[string]map[string]bool
}

// feed is the run's subscription to one mailbox and the events forwarded to it, in arrival
// order and each ID once. The mailbox knows it as name, the path of the first wait that
// subscribed, and keeps it until until. readers counts the waits on it. subscribed is the
// last Subscribe sent for it, and needs holds the Until each wait on it needs, by path.
type feed struct {
	key        MailboxKey
	name       string
	until      time.Time
	readers    int
	seen       map[string]bool
	events     []map[string]any
	subscribed workflow.Future
	needs      map[string]time.Time
}

// need is the latest Until a wait on the feed needs.
func (f *feed) need() time.Time {
	var until time.Time
	for _, u := range f.needs {
		if u.After(until) {
			until = u
		}
	}
	return until
}

// cursor is one wait's place in its mailbox's feed. Events before next have been tested
// against the step's filter. joined is set when the wait joined another wait's Subscribe.
type cursor struct {
	feed   *feed
	next   int
	joined bool
}

func newWaits(ctx workflow.Context) waits {
	return waits{signals: workflow.GetSignalChannel(ctx, WaitEventSignal), feeds: map[MailboxKey]*feed{}, subs: map[string]*cursor{}}
}

func (w *waits) add(e WaitEvent) {
	id, _ := e.Event["id"].(string)
	for _, f := range w.feeds {
		if f.name == e.Step && !f.seen[id] {
			f.seen[id] = true
			f.events = append(f.events, e.Event)
		}
	}
}

func renderWaitValue(b *expr.Budget, w *ir.WaitEventStep, vars map[string]any) renderedStep {
	v, err := b.Value(w.Value, vars)
	if err != nil {
		var out renderedStep
		out.fail("correlation.value", err)
		return out
	}
	if s := expr.Format(v); s != "" {
		return renderedStep{Value: s}
	}
	return renderedStep{Err: "correlation.value is empty"}
}

type matched struct {
	Index int
	// A history recorded before the field existed decodes it as zero: every event was tested.
	Untested int `json:",omitempty"`
	failure
}

type matchInput struct {
	Filter string
	Vars   map[string]any
	Events []map[string]any
	// Taken holds the IDs of the events earlier visits of the wait took.
	Taken map[string]bool `json:",omitempty"`
}

func evalMatch(ctx context.Context, in matchInput) (matched, error) {
	out := matchEvent(ctx, in.Filter, in.Vars, in.Events, in.Taken)
	return out, out.attemptError()
}

// matchEvent finds the first pending event that isn't taken and that the filter accepts.
// The events the budget did not reach are Untested, and the next evaluation starts from the
// first of them.
func matchEvent(ctx context.Context, filter string, vars map[string]any, events []map[string]any, taken map[string]bool) matched {
	out := matched{Index: -1}
	b := expr.NewBudget(ctx)
	for i, ev := range events {
		if id, _ := ev["id"].(string); taken[id] {
			continue
		}
		if filter == "" {
			out.Index = i
			return out
		}
		v := maps.Clone(vars)
		v["event"] = ev
		ok, err := b.Bool(filter, v)
		exhausted := errors.Is(err, context.DeadlineExceeded) || (err != nil && b.Spent())
		switch {
		case exhausted && i > 0:
			// The events before this one used the budget up.
			out.Untested = len(events) - i
			return out
		case errors.Is(err, context.DeadlineExceeded):
			out.fail("filter", err)
			out.Untested = len(events)
			return out
		case err != nil:
			out.fail("filter", err)
			if b.Spent() {
				out.Untested = len(events) - i - 1
				return out
			}
		case ok:
			out.Index = i
			return out
		}
	}
	return out
}

type waitValue struct {
	Wait *ir.WaitEventStep
	Vars map[string]any
}

type waitValues struct {
	Values []waitValue
	Limit  int
}

func evalWaitValues(ctx context.Context, in waitValues) ([]renderedStep, error) {
	out := make([]renderedStep, len(in.Values))
	b := expr.NewBudget(ctx)
	for i, v := range in.Values {
		out[i] = renderWaitValue(b, v.Wait, v.Vars)
		if err := out[i].attemptError(); err != nil {
			return out, err
		}
	}
	if f, ok := tooLarge(ErrInputTooLarge, "the correlation values", out, in.Limit); ok {
		for i := range out {
			out[i] = renderedStep{failure: f}
		}
	}
	return out, nil
}

// earlyValues renders the values of waits that subscribe before their steps start. A batch
// whose evaluation gave up, or whose values are too large, is left out, and each of its
// waits subscribes when its step starts, which renders the value again and reports the
// error or skips the step.
func (r *runner) earlyValues(ctx workflow.Context, values []waitValue) ([]renderedStep, error) {
	rendered, err := evaluate(ctx, r, evalWaitValues, waitValues{Values: values, Limit: r.limit})
	if err != nil {
		if temporal.IsCanceledError(err) {
			return nil, err
		}
		workflow.GetLogger(ctx).Warn("early subscription skipped: the wait's value did not evaluate", "error", err)
		return nil, nil
	}
	return rendered, nil
}

// subscribeEarly subscribes every wait whose value reads no steps, at the top level or in a
// parallel, so an event that arrives while earlier steps run is kept. Waits in a forEach
// subscribe when it starts, in subscribeItems.
func (r *runner) subscribeEarly(ctx workflow.Context, top *scope) error {
	var early []ir.Step
	bounds := map[string]time.Duration{}
	for _, outer := range r.in.Definition.Steps {
		if outer.ForEach != nil {
			continue
		}
		for step := range ir.Leaves([]ir.Step{outer}) {
			if step.Kind == ir.KindWaitEvent && step.WaitEvent.Early {
				early = append(early, step)
				bounds[step.Name] = r.waitBound(outer.Name)
			}
		}
	}
	if len(early) == 0 {
		return nil
	}
	if !r.local {
		return r.subscribeEarlyBefore(ctx, top, early, bounds)
	}
	values := make([]waitValue, len(early))
	for i, step := range early {
		values[i] = waitValue{Wait: step.WaitEvent, Vars: r.vars(top)}
	}
	rendered, err := r.earlyValues(ctx, values)
	if err != nil {
		return err
	}
	for i, rs := range rendered {
		if rs.Err != "" {
			continue
		}
		if err := r.subscribeWait(ctx, early[i], rs.Value, bounds[early[i].Name]); err != nil {
			return err
		}
	}
	return nil
}

// subscribeEarlyBefore is subscribeEarly as runs started before localEvaluation recorded
// it: each value in a SideEffect of its own, each subscription before the next value.
func (r *runner) subscribeEarlyBefore(ctx workflow.Context, top *scope, early []ir.Step, bounds map[string]time.Duration) error {
	for _, step := range early {
		values := r.vars(top)
		var rendered renderedStep
		if err := workflow.SideEffect(ctx, func(workflow.Context) any {
			return renderWaitValue(expr.NewBudget(context.Background()), step.WaitEvent, values)
		}).Get(&rendered); err != nil {
			return err
		}
		if rendered.Err != "" {
			continue
		}
		if err := r.subscribeWait(ctx, step, rendered.Value, bounds[step.Name]); err != nil {
			return err
		}
	}
	return nil
}

// subscribeWait subscribes a top-level wait and waits for the mailbox to have it.
func (r *runner) subscribeWait(ctx workflow.Context, step ir.Step, value string, bound time.Duration) error {
	if sub := r.subscribe(ctx, step, step.Name, value, bound); sub != nil {
		return sub.Get(ctx, nil)
	}
	return nil
}

// subscribeItems subscribes every item's early waits before the first item starts, so an
// event for an item queued behind concurrency still reaches it. The subscriptions run at
// once.
func (r *runner) subscribeItems(ctx workflow.Context, step ir.Step, scopes []*scope) error {
	if len(scopes) == 0 {
		return nil
	}
	var subs []workflow.Future
	for _, w := range step.ForEach.Steps {
		if w.Kind != ir.KindWaitEvent || !w.WaitEvent.Early {
			continue
		}
		values := make([]waitValue, len(scopes))
		for i, sc := range scopes {
			values[i] = waitValue{Wait: w.WaitEvent, Vars: r.vars(sc)}
		}
		rendered, err := r.earlyValues(ctx, values)
		if err != nil {
			return err
		}
		for i, rs := range rendered {
			if rs.Err == "" {
				if sub := r.subscribe(ctx, w, scopes[i].path(w.Name), rs.Value, step.Timeout); sub != nil {
					subs = append(subs, sub)
				}
			}
		}
	}
	for _, sub := range subs {
		if err := sub.Get(ctx, nil); err != nil {
			return err
		}
	}
	return nil
}

// subscribe makes the wait at path a reader of value's mailbox for bound from now. The
// first wait on a mailbox subscribes, and a later one subscribes again only to keep the
// subscription longer. It returns the Subscribe the wait must see succeed, or nil when
// there is none. A wait that joins a Subscribe still in flight waits for it. When that
// Subscribe fails, the first joined wait to see it sends one Subscribe for every wait on the
// feed, and the others wait for that one, so it doesn't wait with no subscription
// (TestAJoinedWaitSubscribesWhenTheSubscribeItJoinedFails,
// TestJoinedWaitsResubscribeOnceForTheLongestOfThem). A cancelled joined wait stops
// waiting at once and leaves f.until to the Subscribe it joined
// (TestAJoinedWaitEndsWithItsFanOutsTimeout, TestACancelledJoinedWaitLeavesTheSubscribeItJoined).
func (r *runner) subscribe(ctx workflow.Context, step ir.Step, path, value string, bound time.Duration) workflow.Future {
	key := MailboxKey{Namespace: r.in.Definition.Namespace, Source: step.WaitEvent.Source, Key: step.WaitEvent.Key, Value: value}
	f := r.feeds[key]
	if f == nil {
		// The event that started the run can carry the key the run waits on. It doesn't end
		// the wait (TestWaitEventDoesNotMatchTheEventThatStartedTheRun).
		self, _ := r.in.Event["id"].(string)
		f = &feed{key: key, name: path, seen: map[string]bool{self: true}, needs: map[string]time.Time{}}
		r.feeds[key] = f
	}
	f.readers++
	r.subs[path] = &cursor{feed: f}
	// Subscribe can retry for as long as its ScheduleToCloseTimeout before the mailbox has
	// the subscription, so Until allows for that too.
	until := workflow.Now(ctx).Add(bound + startRunOptions.ScheduleToCloseTimeout)
	f.needs[path] = until
	if until.After(f.until) {
		return r.sendSubscribe(ctx, f, until)
	}
	joined := f.subscribed
	if joined == nil || joined.IsReady() || workflow.GetVersion(ctx, "join-subscribe", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return nil
	}
	r.subs[path].joined = true
	done, settle := workflow.NewFuture(ctx)
	workflow.Go(ctx, func(ctx workflow.Context) {
		sub := joined
		err := awaitSubscribe(ctx, sub)
		if err != nil && ctx.Err() == nil {
			f.failed(sub)
			if need := f.need(); need.After(f.until) {
				// Disconnected, so it goes on for the other waits when this one is cancelled.
				dctx, _ := workflow.NewDisconnectedContext(ctx)
				r.sendSubscribe(dctx, f, need)
			}
			sub = f.subscribed
			if err = awaitSubscribe(ctx, sub); err != nil && ctx.Err() == nil {
				f.failed(sub)
			}
		}
		settle.Set(nil, err)
	})
	return done
}

// awaitSubscribe waits for sub, or for ctx to be cancelled, which Future.Get ignores.
func awaitSubscribe(ctx workflow.Context, sub workflow.Future) error {
	var err error
	workflow.NewSelector(ctx).
		AddFuture(sub, func(sub workflow.Future) { err = sub.Get(ctx, nil) }).
		AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) { err = ctx.Err() }).
		Select(ctx)
	return err
}

// failed zeroes until when sub, the feed's latest Subscribe, failed, so the next wait on the
// key subscribes.
func (f *feed) failed(sub workflow.Future) {
	if f.subscribed == sub {
		f.until = time.Time{}
	}
}

// sendSubscribe subscribes the feed until until. The mailbox replaces the run's subscriber
// with each Subscribe, so a Subscribe after a failed one asks for the latest Until a wait on
// the feed needs, not only the sender's.
func (r *runner) sendSubscribe(ctx workflow.Context, f *feed, until time.Time) workflow.Future {
	if need := f.need(); need.After(until) && workflow.GetVersion(ctx, "join-subscribe", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
		until = need
	}
	f.until = until
	var a *Activities
	sub := Subscriber{Run: r.id, Step: f.name, Until: until}
	f.subscribed = workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, startRunOptions), a.Subscribe, SubscribeInput{MailboxKey: f.key, Subscriber: sub})
	return f.subscribed
}

// waitBound is the longest the run can take from now to the end of the named step: each
// step's timeout up to it, times its attempts for an agent step. The mailbox drops the
// subscription after that, in case the run ends without unsubscribing.
func (r *runner) waitBound(name string) time.Duration {
	var d time.Duration
	for _, s := range r.in.Definition.Steps {
		attempts := 1
		if s.Kind == ir.KindAgent {
			attempts = max(s.MaxAttempts, 1)
		}
		d += s.Timeout * time.Duration(attempts)
		if s.Name == name {
			break
		}
	}
	return d
}

// unsubscribe ends the wait at path, and once no wait reads its mailbox, tells the mailbox
// to forget the run. A cancelled context leaves it to the fan-out or to unsubscribeAll. A
// mailbox that has closed has nothing to forget, so its error is ignored.
func (r *runner) unsubscribe(ctx workflow.Context, path string) {
	c, ok := r.subs[path]
	if !ok || ctx.Err() != nil {
		return
	}
	delete(r.subs, path)
	f := c.feed
	delete(f.needs, path)
	if f.readers--; f.readers > 0 {
		return
	}
	delete(r.feeds, f.key)
	_ = workflow.SignalExternalWorkflow(ctx, f.key.ID(), "", UnsubscribeSignal, Subscriber{Run: r.id, Step: f.name}).Get(ctx, nil)
}

// unsubscribeAll drops the subscriptions of waits the run never finished, such as an early
// one behind a failed step. It runs disconnected, so a cancelled run cleans up too. Paths
// go in definition order, then sorted, so the commands are the same on replay.
func (r *runner) unsubscribeAll(ctx workflow.Context) {
	if len(r.subs) == 0 {
		return
	}
	dctx, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	for _, step := range r.in.Definition.Steps {
		r.unsubscribe(dctx, step.Name)
	}
	for _, path := range slices.Sorted(maps.Keys(r.subs)) {
		r.unsubscribe(dctx, path)
	}
}

// waitEvent ends with the first forwarded event the filter accepts, or at the step's
// timeout. While any wait is open, the run's search attributes name the first one's step
// and mailbox. Inside a fan-out, the deadline is the fan-out's, which bounds every wait in it.
func (r *runner) waitEvent(ctx workflow.Context, sc *scope, step ir.Step, rendered renderedStep) (StepResult, error) {
	path := sc.path(step.Name)
	if _, ok := r.subs[path]; !ok {
		var bound time.Duration
		switch {
		case !sc.deadline.IsZero():
			bound = sc.deadline.Sub(workflow.Now(ctx))
		case sc.visit > 0:
			bound = step.Timeout
		default:
			bound = r.waitBound(step.Name)
		}
		if sub := r.subscribe(ctx, step, path, rendered.Value, bound); sub != nil {
			if err := sub.Get(ctx, nil); err != nil {
				// The mailbox has no subscription, so the next wait on the key subscribes. A
				// joined wait leaves that to the Subscribe it joined.
				c := r.subs[path]
				delete(c.feed.needs, path)
				if !c.joined {
					c.feed.until = time.Time{}
				}
				return StepResult{}, err
			}
		}
	}
	defer r.unsubscribe(ctx, path)
	deadline := workflow.Now(ctx).Add(step.Timeout)
	if !sc.deadline.IsZero() {
		deadline = sc.deadline
	}
	if r.waiting == 0 {
		if err := workflow.UpsertTypedSearchAttributes(ctx,
			stepKey.ValueSet(step.Name),
			kindKey.ValueSet(string(ir.KindWaitEvent)),
			DeadlineKey.ValueSet(deadline),
			WaitKey.ValueSet(r.subs[path].feed.key.ID()),
		); err != nil {
			return StepResult{}, err
		}
	}
	r.waiting++
	defer func() {
		if r.waiting--; r.waiting == 0 {
			_ = workflow.UpsertTypedSearchAttributes(ctx, stepKey.ValueUnset(), kindKey.ValueUnset(), DeadlineKey.ValueUnset(), WaitKey.ValueUnset())
		}
	}()

	tctx, cancel := workflow.WithCancel(ctx)
	defer cancel()
	timer := workflow.NewTimer(tctx, step.Timeout)
	c := r.subs[path]
	for {
		ev, err := r.match(ctx, sc, step, c)
		if err != nil {
			return StepResult{}, err
		}
		if ev != nil {
			if r.consumed != nil {
				site := sc.site(step.Name)
				if r.consumed[site] == nil {
					r.consumed[site] = map[string]bool{}
				}
				id, _ := ev["id"].(string)
				r.consumed[site][id] = true
			}
			return StepResult{Status: StatusSucceeded, Output: map[string]any{"event": ev}}, nil
		}
		// Whichever wait wakes first moves every forward into its mailbox's feed, and the
		// other waits wake on their own feed growing.
		newEvents := func() bool { return r.signals.Len() > 0 || c.next < len(c.feed.events) }
		if err := workflow.Await(ctx, func() bool { return newEvents() || timer.IsReady() }); err != nil {
			return StepResult{}, err
		}
		if newEvents() {
			continue
		}
		if err := timer.Get(ctx, nil); err != nil {
			return StepResult{}, err
		}
		if step.WaitEvent.ContinueOnTimeout {
			return StepResult{Status: StatusTimedOut, Output: map[string]any{}}, nil
		}
		return StepResult{}, finalError(ErrTimedOut, "no matching event within the %s timeout", step.Timeout)
	}
}

// match moves forwarded events into their mailboxes' feeds and tests the events past the
// wait's cursor against the step's filter in arrival order.
func (r *runner) match(ctx workflow.Context, sc *scope, step ir.Step, c *cursor) (map[string]any, error) {
	var w WaitEvent
	for r.signals.ReceiveAsync(&w) {
		r.add(w)
		w = WaitEvent{}
	}
	pending := c.feed.events[c.next:]
	if len(pending) == 0 {
		return nil, nil
	}
	m, err := evaluate(ctx, r, evalMatch, matchInput{Filter: step.WaitEvent.Filter, Vars: r.vars(sc), Events: pending, Taken: r.consumed[sc.site(step.Name)]})
	if err != nil {
		return nil, expressionFailed("step "+step.Name, err)
	}
	if m.Retry {
		return nil, finalError(ErrExpression, "step %s: %s", step.Name, m.Err)
	}
	c.next += len(pending) - m.Untested
	if m.Err != "" {
		workflow.GetLogger(ctx).Warn("wait filter failed on an event", "step", step.Name, "error", m.Err)
	}
	if m.Index < 0 {
		return nil, nil
	}
	return pending[m.Index], nil
}
