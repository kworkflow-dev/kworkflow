package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// maxWaitBytes is the JSON that one visit of each of a run's waits may return in all, half of what a
// rendered step may hold, so the next step can pass the events on (TestTheHistoryHoldsTwentyFullShares).
const maxWaitBytes = maxValueBytes / 2

// waits are the run's mailbox subscriptions. A wait is known by its site: the step's name,
// or <forEach>/<index>/<step> inside a forEach. The run subscribes once to each mailbox,
// however many of its waits use that key, because a mailbox forwards its whole buffer to
// each new subscriber and each later event to each. A stage that the run can come back to
// keeps its subscription between visits, until a visit has another value or the run ends
// (TestAWaitThatComesBackKeepsItsSubscription). Every forward arrives on one signal
// channel and waits there until a waiting step moves it into its mailbox's feed, which
// every wait on that key reads. waiting counts the waits in progress, which share the
// run's wait search attributes.
type waits struct {
	signals workflow.ReceiveChannel
	feeds   map[MailboxKey]*feed
	subs    map[string]*cursor
	waiting int
	// consumed holds, for each wait's site in a graph run, the IDs of the events its visits
	// returned. A wait never takes an event an earlier visit of it took (TestARevisitedWaitTakesANewEvent,
	// TestRevisitedWaitsOnAnotherWaitsFeedTakeANewEvent). Other waits can take it
	// (TestTwoWaitsInAParallelStageTakeTheSameEvent, TestWaitsInTwoStagesTakeTheSameEvent).
	// It is nil in a linear run.
	consumed map[string]map[string]bool
}

// feed is the run's subscription to one mailbox and the events forwarded to it, in arrival
// order and each ID once. The mailbox knows it as name, the path of the first wait that
// subscribed, and keeps it until until. readers counts the waits on it. subscribed is the
// last Subscribe sent for it, and needs holds the Until each wait on it needs, by site.
type feed struct {
	key     MailboxKey
	name    string
	until   time.Time
	readers int
	seen    map[string]bool
	events  []map[string]any
	// forwards holds what the mailbox sent of each event by the event's id. An event that a visit gave back has no
	// Traceparent there any more.
	forwards   map[string]ForwardedEvent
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

// cursor is one wait's place in its mailbox's feed. This visit has tested the events before
// next against the step's filter, and some visit those before tested. joined is set when the
// wait joined another wait's Subscribe, and keep when the subscription outlasts the visit. step and sc are the wait's.
// told is how many of the feed's events the wait's asks and now have read, or -1 for none of this feed.
type cursor struct {
	step   ir.Step
	sc     *scope
	feed   *feed
	next   int
	tested int
	told   int
	joined bool
	keep   bool
}

func newWaits(ctx workflow.Context) waits {
	return waits{signals: workflow.GetSignalChannel(ctx, WaitEventSignal), feeds: map[MailboxKey]*feed{}, subs: map[string]*cursor{}}
}

// receive moves the forwards that arrived into their mailboxes' feeds.
func (r *runner) receive() {
	var w WaitEvent
	for r.signals.ReceiveAsync(&w) {
		r.add(w)
		w = WaitEvent{}
	}
}

func (r *runner) add(e WaitEvent) {
	for _, f := range r.feeds {
		if f.name != e.Step {
			continue
		}
		var added []ForwardedEvent
		for _, ev := range e.Events {
			if id := eventID(ev.Event); !f.seen[id] {
				f.seen[id], f.forwards[id] = true, ev
				f.events = append(f.events, ev.Event)
				added = append(added, ev)
			}
		}
		for _, site := range slices.Sorted(maps.Keys(r.subs)) {
			if c := r.subs[site]; c.feed == f {
				r.showLater(c, added...)
			}
		}
	}
}

func eventID(ev map[string]any) string {
	id, _ := ev["id"].(string)
	return id
}

func renderWaitValue(b *expr.Budget, w *ir.WaitEventStep, vars map[string]any) renderedStep {
	v, err := b.Value(w.Value, vars)
	if err != nil {
		var out renderedStep
		out.fail("correlation.value", err)
		return out
	}
	switch s := expr.Format(v); {
	case s == "":
		return renderedStep{Err: "correlation.value is empty"}
	case len(s) > maxWaitValue:
		return renderedStep{Err: fmt.Sprintf("correlation.value is %d bytes, more than the %d it may have", len(s), maxWaitValue), ErrType: ErrInputTooLarge}
	default:
		return renderedStep{Value: s}
	}
}

// matched holds the indexes of the events a filter accepted, and their size as JSON. The last
// Untested events weren't tested. Full says that the wait had no room for the first of them.
type matched struct {
	Indexes  []int `json:",omitempty"`
	Bytes    int   `json:",omitempty"`
	Untested int   `json:",omitempty"`
	Full     bool  `json:",omitempty"`
	failure
}

type matchInput struct {
	Filter string
	Vars   map[string]any
	Events []map[string]any
	// Taken holds the IDs of the events earlier visits of the wait took.
	Taken map[string]bool `json:",omitempty"`
	// Got is how many events this visit has, and Room the bytes of JSON left for more.
	Got  int
	Room int
}

func evalMatch(ctx context.Context, in matchInput) (matched, error) {
	out := matchEvents(ctx, in)
	return out, out.attemptError()
}

// matchEvents finds the pending events that aren't taken and that the filter accepts, until
// the visit has no room. It returns at most ir.MaxItems, so a forEach can run over them, and
// the first whatever its size. The events the budget did not reach are Untested, and the next
// evaluation starts from the first of them.
func matchEvents(ctx context.Context, in matchInput) matched {
	var out matched
	b := expr.NewBudget(ctx)
	for i, ev := range in.Events {
		if in.Taken[eventID(ev)] {
			continue
		}
		ok, err := true, error(nil)
		if in.Filter != "" {
			v := maps.Clone(in.Vars)
			v["event"] = ev
			ok, err = b.Bool(in.Filter, v)
		}
		exhausted := errors.Is(err, context.DeadlineExceeded) || (err != nil && b.Spent())
		switch {
		case exhausted && i > 0:
			// The events before this one used the budget up.
			out.Untested = len(in.Events) - i
			return out
		case errors.Is(err, context.DeadlineExceeded):
			out.fail("filter", err)
			out.Untested = len(in.Events)
			return out
		case err != nil:
			out.fail("filter", err)
			if b.Spent() {
				out.Untested = len(in.Events) - i - 1
				return out
			}
		case ok:
			data, _ := json.Marshal(ev)
			if got := in.Got + len(out.Indexes); got == ir.MaxItems || got > 0 && out.Bytes+len(data) > in.Room {
				out.Untested, out.Full = len(in.Events)-i, true
				return out
			}
			out.Indexes, out.Bytes = append(out.Indexes, i), out.Bytes+len(data)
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
// error or skips the step. The render's marker has the values, and so have the subscriptions that follow
// (TestTheValuesOfEarlyWaitsFitInAWrite).
func (r *runner) earlyValues(ctx workflow.Context, step string, values []waitValue) ([]renderedStep, error) {
	most := min(r.valueLimit(), len(values)*maxWaitValue)
	if err := r.charge(ctx, step, most, 0); err != nil {
		return nil, err
	}
	done := r.renders(ctx, most)
	rendered, err := evaluate(ctx, evalWaitValues, waitValues{Values: values, Limit: r.valueLimit()})
	done()
	if err != nil {
		if temporal.IsCanceledError(err) {
			return nil, err
		}
		workflow.GetLogger(ctx).Warn("early subscription skipped: the wait's value did not evaluate", "error", err)
		return nil, nil
	}
	size := encodedSize(rendered)
	return rendered, r.charge(ctx, step, size, size)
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
	values := make([]waitValue, len(early))
	for i, step := range early {
		values[i] = waitValue{Wait: step.WaitEvent, Vars: r.vars(top)}
	}
	rendered, err := r.earlyValues(ctx, early[0].Name, values)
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

// subscribeWait subscribes a top-level wait and waits for the mailbox to have it.
func (r *runner) subscribeWait(ctx workflow.Context, step ir.Step, value string, bound time.Duration) error {
	if sub := r.subscribe(ctx, r.top, step, value, bound); sub != nil {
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
		rendered, err := r.earlyValues(ctx, w.Name, values)
		if err != nil {
			return err
		}
		for i, rs := range rendered {
			if rs.Err == "" {
				if sub := r.subscribe(ctx, scopes[i], w, rs.Value, step.Timeout); sub != nil {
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

// subscribe makes sc's wait step a reader of value's mailbox for bound from now. A wait that kept its
// subscription for this mailbox reads its feed from the first event again, because its filter may accept one now that it refused before
// (TestAFilterThatChangesTestsRefusedEventsAgain), and subscribes again, which moves the
// subscription's Until and brings back one that the mailbox lost. The first wait on a
// mailbox subscribes, and a later one subscribes again only to keep the subscription longer. It returns the Subscribe the wait must see succeed, or nil when
// there is none. A wait that joins a Subscribe still in flight waits for it. When that
// Subscribe fails, the first joined wait to see it sends one Subscribe for every wait on the
// feed, and the others wait for that one, so it doesn't wait with no subscription
// (TestAJoinedWaitSubscribesWhenTheSubscribeItJoinedFails,
// TestJoinedWaitsResubscribeOnceForTheLongestOfThem). A cancelled joined wait stops
// waiting at once and leaves f.until to the Subscribe it joined
// (TestAJoinedWaitEndsWithItsFanOutsTimeout, TestACancelledJoinedWaitLeavesTheSubscribeItJoined).
func (r *runner) subscribe(ctx workflow.Context, sc *scope, step ir.Step, value string, bound time.Duration) workflow.Future {
	site := sc.site(step.Name)
	key := MailboxKey{Namespace: r.in.Definition.Namespace, Source: step.WaitEvent.Source, Key: step.WaitEvent.Key, Value: value}
	c := r.subs[site]
	if c != nil && c.feed.key != key {
		r.unsubscribe(ctx, site)
		c = nil
	}
	f := r.feeds[key]
	if f == nil {
		// The event that started the run can carry the key the run waits on. It doesn't end
		// the wait (TestWaitEventDoesNotMatchTheEventThatStartedTheRun).
		self, _ := r.in.Event["id"].(string)
		f = &feed{key: key, name: sc.path(step.Name), seen: map[string]bool{self: true}, forwards: map[string]ForwardedEvent{}, needs: map[string]time.Time{}}
		r.feeds[key] = f
	}
	var added []map[string]any
	if c == nil {
		f.readers++
		c = &cursor{feed: f, keep: r.returns(), told: -1}
		r.subs[site] = c
		added = f.events
	}
	// The wait's scope can differ from that of its last visit.
	c.step, c.sc = step, sc
	for _, ev := range added {
		r.showLater(c, f.forwards[eventID(ev)])
	}
	c.next, c.joined = 0, false
	// Subscribe can retry for as long as its ScheduleToCloseTimeout before the mailbox has
	// the subscription, so Until allows for that too.
	until := workflow.Now(ctx).Add(bound + startRunOptions.ScheduleToCloseTimeout)
	f.needs[site] = until
	if until.After(f.until) {
		return r.sendSubscribe(ctx, f, until)
	}
	joined := f.subscribed
	if joined == nil || joined.IsReady() {
		return nil
	}
	c.joined = true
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
	if need := f.need(); need.After(until) {
		until = need
	}
	f.until = until
	var a *Activities
	sub := Subscriber{Run: r.id, Step: f.name, Until: until}
	f.subscribed = workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, startRunOptions), a.Subscribe, SubscribeInput{MailboxKey: f.key, Subscriber: sub})
	return f.subscribed
}

// waitBound is the longest the run can take from now to the end of the named step: each
// step's timeout up to it, times its attempts for an agent step, with the waits between them. The mailbox drops the
// subscription after that, in case the run ends without unsubscribing.
func (r *runner) waitBound(name string) time.Duration {
	var d time.Duration
	for _, s := range r.in.Definition.Steps {
		attempts := 1
		if s.Kind == ir.KindAgent {
			attempts = max(s.MaxAttempts, 1)
		}
		d += s.Timeout*time.Duration(attempts) + maxRetryWaits(attempts)
		if s.Name == name {
			break
		}
	}
	return d
}

// returns says whether the run can come back to the stage it is in. A message can send it to
// any stage of MessagesTo. No step of a linear run runs twice.
func (r *runner) returns() bool {
	def := r.in.Definition
	if len(def.Stages) == 0 {
		return false
	}
	edges := map[string][]string{}
	for _, st := range def.Stages {
		for _, t := range st.Next {
			edges[st.Name] = append(edges[st.Name], t.To)
		}
	}
	return ir.Reach(slices.Concat(edges[r.now.Name], def.MessagesTo), edges)[r.now.Name]
}

// giveBack makes the events that a visit of the wait at site returned untaken.
func (r *runner) giveBack(site string, output map[string]any) {
	events, _ := output["events"].([]map[string]any)
	for _, ev := range events {
		delete(r.consumed[site], eventID(ev))
		if c, ok := r.subs[site]; ok {
			// The run's span has its link already.
			c.feed.forwards[eventID(ev)] = ForwardedEvent{Event: ev, Accepted: c.feed.forwards[eventID(ev)].Accepted}
		}
		if r.shows != nil {
			r.shows.verdicts[eventID(ev)] = accepted
		}
	}
}

// leave ends a visit of the wait at site, which unsubscribes unless the run can come back.
func (r *runner) leave(ctx workflow.Context, site string) {
	if c, ok := r.subs[site]; ok && !c.keep {
		r.unsubscribe(ctx, site)
	}
}

// unsubscribe ends the wait at site, and once no wait reads its mailbox, tells the mailbox
// to forget the run. A cancelled context leaves it to the fan-out or to unsubscribeAll. A
// mailbox that has closed has nothing to forget, so its error is ignored.
func (r *runner) unsubscribe(ctx workflow.Context, site string) {
	c, ok := r.subs[site]
	if !ok || ctx.Err() != nil {
		return
	}
	delete(r.subs, site)
	f := c.feed
	delete(f.needs, site)
	if f.readers--; f.readers > 0 {
		return
	}
	delete(r.feeds, f.key)
	_ = workflow.SignalExternalWorkflow(ctx, f.key.ID(), "", UnsubscribeSignal, Subscriber{Run: r.id, Step: f.name}).Get(ctx, nil)
}

// unsubscribeAll drops the subscriptions that the run kept, and those of waits it never
// finished, such as an early one behind a failed step. It runs disconnected, so a cancelled
// run cleans up too. Sites go in definition order, then sorted, so the commands are the same
// on replay.
func (r *runner) unsubscribeAll(ctx workflow.Context) {
	if len(r.subs) == 0 {
		return
	}
	dctx, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	for _, step := range r.in.Definition.Steps {
		r.unsubscribe(dctx, step.Name)
	}
	for _, site := range slices.Sorted(maps.Keys(r.subs)) {
		r.unsubscribe(dctx, site)
	}
}

// waitEvent ends with every forwarded event the filter accepts, once there is one, at a message
// that goes to another stage, or at the step's timeout. With CollectFor it goes on for that long after
// the first one (TestAWaitCollectsWhatComesCloseBehind). While any wait is open, the run's search
// attributes name the first one's step and mailbox. Inside a fan-out, the deadline is the fan-out's,
// which bounds every wait in it.
func (r *runner) waitEvent(ctx workflow.Context, sc *scope, step ir.Step, rendered renderedStep) (StepResult, error) {
	site := sc.site(step.Name)
	// An early wait has its subscription already.
	if _, ok := r.subs[site]; !ok || sc.visit > 0 {
		var bound time.Duration
		switch {
		case !sc.deadline.IsZero():
			bound = sc.deadline.Sub(workflow.Now(ctx))
		case sc.visit > 0:
			bound = step.Timeout
		default:
			bound = r.waitBound(step.Name)
		}
		if sub := r.subscribe(ctx, sc, step, rendered.Value, bound); sub != nil {
			if err := sub.Get(ctx, nil); err != nil {
				// The mailbox has no subscription, so the next wait on the key subscribes. A
				// joined wait leaves that to the Subscribe it joined.
				c := r.subs[site]
				delete(c.feed.needs, site)
				if !c.joined {
					c.feed.until = time.Time{}
				}
				return StepResult{}, err
			}
		}
	}
	defer r.leave(ctx, site)
	deadline := workflow.Now(ctx).Add(step.Timeout)
	if !sc.deadline.IsZero() {
		deadline = sc.deadline
	}
	if r.waiting == 0 {
		if err := workflow.UpsertTypedSearchAttributes(ctx,
			stepKey.ValueSet(step.Name),
			kindKey.ValueSet(string(ir.KindWaitEvent)),
			DeadlineKey.ValueSet(deadline),
			WaitKey.ValueSet(r.subs[site].feed.key.ID()),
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
	var collected workflow.Future
	var events []map[string]any
	c, room := r.subs[site], r.waitRoom(sc)
	for {
		more, full, err := r.match(ctx, sc, step, c, len(events), &room)
		if err != nil {
			return StepResult{}, err
		}
		events = append(events, more...)
		if step.WaitEvent.Live && sc == r.top && len(c.feed.events) > c.told {
			r.retell(ctx, sc, step, c.feed.key.Value)
		}
		if len(events) > 0 && collected == nil && step.WaitEvent.CollectFor > 0 {
			collected = workflow.NewTimer(tctx, step.WaitEvent.CollectFor)
		}
		collecting := collected != nil && !collected.IsReady() && !timer.IsReady() && !full
		if len(events) > 0 && !collecting {
			if r.consumed != nil && r.consumed[site] == nil {
				r.consumed[site] = map[string]bool{}
			}
			if sc == r.top {
				r.returnedEvents(events)
			}
			for _, ev := range events {
				id := eventID(ev)
				traceEvent(ctx, step.Name, c.feed.forwards[id].Traceparent)
				r.judge(id, returned)
				if r.consumed != nil {
					r.consumed[site][id] = true
				}
			}
			return StepResult{Status: StatusSucceeded, Output: map[string]any{"event": events[0], "events": events}}, nil
		}
		// Whichever wait wakes first moves every forward into its mailbox's feed, and the
		// other waits wake on their own feed growing.
		newEvents := func() bool { return r.signals.Len() > 0 || c.next < len(c.feed.events) }
		replied := func() bool { return sc == r.top && r.interrupts(step.Name) != nil }
		if err := workflow.Await(ctx, func() bool {
			return newEvents() || replied() || timer.IsReady() || collected != nil && collected.IsReady()
		}); err != nil {
			return StepResult{}, err
		}
		if newEvents() {
			continue
		}
		// The events collected so far aren't taken, so the next visit returns them.
		if replied() {
			return StepResult{Status: StatusReplied, Output: emptyOutput(step)}, nil
		}
		if len(events) > 0 {
			continue
		}
		if err := timer.Get(ctx, nil); err != nil {
			return StepResult{}, err
		}
		if step.WaitEvent.ContinueOnTimeout {
			return StepResult{Status: StatusTimedOut, Output: emptyOutput(step)}, nil
		}
		return StepResult{}, finalError(ErrTimedOut, "no matching event within the %s timeout", step.Timeout)
	}
}

// retell evaluates the texts of the wait that runs again, with the events that came since
// (TestAWaitsTextsFollowWhatArrived).
func (r *runner) retell(ctx workflow.Context, sc *scope, step ir.Step, value string) {
	asks, now := r.waitTexts(ctx, sc, step, value)
	if asks == r.now.Asks && now == r.now.Now {
		return
	}
	if asks != "" && r.now.Asks == "" {
		r.now.Asked = new(workflow.Now(ctx))
	}
	r.now.Asks, r.now.Now = asks, now
	r.changed(asks != "")
}

// match moves forwarded events into their mailboxes' feeds and tests the events past the
// wait's cursor against the step's filter in arrival order, until it has tested them all or
// the visit is full. had is how many events the visit has already, and room the bytes left for
// more.
func (r *runner) match(ctx workflow.Context, sc *scope, step ir.Step, c *cursor, had int, room *int) (got []map[string]any, full bool, err error) {
	r.receive()
	taken := r.consumed[sc.site(step.Name)]
	for {
		pending := c.feed.events[c.next:]
		if len(pending) == 0 {
			return got, false, nil
		}
		m, err := evaluate(ctx, evalMatch, matchInput{Filter: step.WaitEvent.Filter, Vars: r.vars(sc), Events: pending, Taken: taken, Got: had + len(got), Room: *room})
		if err != nil {
			return nil, false, expressionFailed("step "+step.Name, err)
		}
		if m.Retry {
			return nil, false, finalError(ErrExpression, "step %s: %s", step.Name, m.Err)
		}
		if m.Err != "" {
			workflow.GetLogger(ctx).Warn("wait filter failed on an event", "step", step.Name, "error", m.Err)
		}
		tested := len(pending) - m.Untested
		r.refused(ctx, sc, step, c, tested, m.Indexes)
		for i, ev := range pending[:tested] {
			switch id := eventID(ev); {
			case slices.Contains(m.Indexes, i):
				r.judge(id, accepted)
			case !taken[id]:
				r.judge(id, refused)
			}
		}
		for _, i := range m.Indexes {
			got = append(got, pending[i])
		}
		*room -= m.Bytes
		c.next += tested
		c.tested = max(c.tested, c.next)
		if m.Full {
			workflow.GetLogger(ctx).Info("a wait returned as many events as it may", "step", step.Name, "events", had+len(got))
			return got, true, nil
		}
	}
}

// refused logs the events that the filter refused, of the first n past the cursor, and adds
// them to the run's span. It names an event once, on the first visit that tests it
// (TestAWaitNamesTheEventsItsFilterRefused).
func (r *runner) refused(ctx workflow.Context, sc *scope, step ir.Step, c *cursor, n int, accepted []int) {
	for i := max(c.tested-c.next, 0); i < n; i++ {
		id := eventID(c.feed.events[c.next+i])
		if !slices.Contains(accepted, i) && !r.consumed[sc.site(step.Name)][id] {
			workflow.GetLogger(ctx).Info("event refused by the wait's filter", "step", step.Name, "visit", sc.visit, "event", id)
			traceRefused(ctx, step.Name, id)
		}
	}
}

// waitRoom is the bytes of JSON that one visit of a wait may return: an equal share of
// maxWaitBytes for each wait of the definition, and in a forEach for each item.
func (r *runner) waitRoom(sc *scope) int {
	waits := 0
	for leaf := range ir.Leaves(r.in.Definition.AllSteps()) {
		if leaf.Kind == ir.KindWaitEvent {
			waits++
		}
	}
	if sc.item != nil {
		waits *= sc.item.of
	}
	return maxWaitBytes / waits
}
