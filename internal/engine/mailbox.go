package engine

import (
	"cmp"
	"encoding/json"
	"slices"
	"time"

	"go.temporal.io/sdk/workflow"
)

// Mailbox signal names. A run receives forwarded events on WaitEventSignal.
const (
	EventSignal       = "event"
	SubscribeSignal   = "subscribe"
	UnsubscribeSignal = "unsubscribe"
	WaitEventSignal   = "kw-wait-event"
)

// A mailbox buffers at most maxBufferedEvents events and maxBufferedBytes of their JSON,
// so the state that continue-as-new carries stays well under Temporal's 2 MB payload limit.
const (
	maxBufferedEvents = 100
	maxBufferedBytes  = 1 << 20
)

// MailboxState is one correlation key value's buffer and subscribers. It is the mailbox's
// input, so continue-as-new carries it over.
type MailboxState struct {
	Namespace   string
	Source      string
	Key         string
	Retention   time.Duration
	Events      []BufferedEvent
	Subscribers []Subscriber
}

// BufferedEvent is an event the mailbox keeps for runs that subscribe later. Size is the
// length of its JSON.
type BufferedEvent struct {
	ID        string
	At        time.Time
	Retention time.Duration
	Size      int
	Event     map[string]any
}

func (b BufferedEvent) expiry(fallback time.Duration) time.Time {
	return b.At.Add(cmp.Or(b.Retention, fallback))
}

// Subscriber is one run's waitEvent step. The mailbox drops it after Until, so a run that
// ended without unsubscribing is cleaned up.
type Subscriber struct {
	Run   string
	Step  string
	Until time.Time
}

// MailboxEvent is the event signal. Retention is the source's at accept time.
type MailboxEvent struct {
	Event     map[string]any
	Retention time.Duration
}

// WaitEvent is what a mailbox forwards to a run.
type WaitEvent struct {
	Step  string
	Event map[string]any
}

// EventMailbox is the single writer for one correlation key value. Events and
// subscriptions reach it through one history, so whichever arrives second sees the
// first: an event before its subscriber is buffered, and an event after it is forwarded.
// It completes once it holds no events and no subscribers. A cancel changes nothing, because
// runs still need its events (TestACancelledMailboxStillDelivers).
func EventMailbox(ctx workflow.Context, st MailboxState) error {
	ctx, done := workflow.NewDisconnectedContext(ctx)
	defer done()
	for {
		st.expire(workflow.Now(ctx))
		sel := st.signals(ctx)
		idle := len(st.Events) == 0 && len(st.Subscribers) == 0
		if idle || workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
			// A signal already delivered to this task would be lost by closing, so handle it
			// first. One that arrives later makes Temporal reject the close and run again.
			if sel.HasPending() {
				sel.Select(ctx)
				continue
			}
			if idle {
				return nil
			}
			return workflow.NewContinueAsNewError(ctx, MailboxWorkflowName, st)
		}
		tctx, cancel := workflow.WithCancel(ctx)
		sel.AddFuture(workflow.NewTimer(tctx, st.nextExpiry().Sub(workflow.Now(ctx))), func(workflow.Future) {})
		sel.Select(ctx)
		cancel()
	}
}

func (m *MailboxState) signals(ctx workflow.Context) workflow.Selector {
	sel := workflow.NewSelector(ctx)
	sel.AddReceive(workflow.GetSignalChannel(ctx, EventSignal), func(c workflow.ReceiveChannel, _ bool) {
		var e MailboxEvent
		c.Receive(ctx, &e)
		m.event(ctx, e)
	})
	sel.AddReceive(workflow.GetSignalChannel(ctx, SubscribeSignal), func(c workflow.ReceiveChannel, _ bool) {
		var s Subscriber
		c.Receive(ctx, &s)
		m.subscribe(ctx, s)
	})
	sel.AddReceive(workflow.GetSignalChannel(ctx, UnsubscribeSignal), func(c workflow.ReceiveChannel, _ bool) {
		var s Subscriber
		c.Receive(ctx, &s)
		m.unsubscribe(s)
	})
	return sel
}

// event buffers a new event and forwards it to every subscriber. A redelivered event
// is dropped. It is forwarded before it is buffered, so a full buffer doesn't keep a
// waiting run from getting it (TestMailboxBufferIsBounded).
func (m *MailboxState) event(ctx workflow.Context, e MailboxEvent) {
	m.expire(workflow.Now(ctx))
	// Before each event kept its own retention, the newest event's applied to all of them.
	// Replaying those histories must still do that, as event_mailbox_mixed_retention_v1 does.
	if workflow.GetVersion(ctx, "per-event-retention", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		if e.Retention > 0 {
			m.Retention = e.Retention
		}
		e.Retention = 0
	}
	id, _ := e.Event["id"].(string)
	outcome := "duplicate"
	if !slices.ContainsFunc(m.Events, func(b BufferedEvent) bool { return b.ID == id }) {
		outcome = "buffered"
		for _, s := range slices.Clone(m.Subscribers) {
			if m.forward(ctx, s, e.Event) {
				outcome = "forwarded"
			}
		}
		data, _ := json.Marshal(e.Event)
		m.buffer(ctx, BufferedEvent{ID: id, At: workflow.Now(ctx), Retention: e.Retention, Size: len(data), Event: e.Event})
	}
	m.count(ctx, outcome)
}

// buffer keeps an event for runs that subscribe later. Over the caps it drops the event
// that expires soonest, the oldest first on a tie. An event over maxBufferedBytes on its own
// is not kept.
func (m *MailboxState) buffer(ctx workflow.Context, b BufferedEvent) {
	if b.Size > maxBufferedBytes {
		m.drop(ctx, b)
		return
	}
	m.Events = append(m.Events, b)
	size := 0
	for _, e := range m.Events {
		size += e.Size
	}
	for len(m.Events) > maxBufferedEvents || size > maxBufferedBytes {
		// Histories from before this evicted the oldest, as event_mailbox_full_mixed_retention_v1 does.
		i := 0
		if workflow.GetVersion(ctx, "evict-soonest-expiring", workflow.DefaultVersion, 1) == 1 {
			i = m.soonestExpiring()
		}
		size -= m.Events[i].Size
		m.drop(ctx, m.Events[i])
		m.Events = slices.Delete(m.Events, i, i+1)
	}
}

// soonestExpiring is the index of the event that expires first. The oldest wins a tie.
func (m *MailboxState) soonestExpiring() int {
	soonest := 0
	for i, e := range m.Events {
		if e.expiry(m.Retention).Before(m.Events[soonest].expiry(m.Retention)) {
			soonest = i
		}
	}
	return soonest
}

func (m *MailboxState) drop(ctx workflow.Context, b BufferedEvent) {
	workflow.GetLogger(ctx).Warn("mailbox full, event dropped", "event", b.ID, "bytes", b.Size, "maxEvents", maxBufferedEvents, "maxBytes", maxBufferedBytes)
	m.count(ctx, "dropped")
}

func (m *MailboxState) count(ctx workflow.Context, outcome string) {
	count(ctx, "kw_correlated_events_total", map[string]string{"namespace": m.Namespace, "source": m.Source, "key": m.Key, "outcome": outcome})
}

// subscribe adds or replaces a subscriber and forwards every buffered event to it. The run
// dedupes, so a repeated subscribe is harmless.
func (m *MailboxState) subscribe(ctx workflow.Context, s Subscriber) {
	m.expire(workflow.Now(ctx))
	m.unsubscribe(s)
	m.Subscribers = append(m.Subscribers, s)
	for _, b := range m.Events {
		if !m.forward(ctx, s, b.Event) {
			return
		}
	}
}

func (m *MailboxState) unsubscribe(s Subscriber) {
	m.Subscribers = slices.DeleteFunc(m.Subscribers, func(x Subscriber) bool { return x.Run == s.Run && x.Step == s.Step })
}

// forward signals the run and drops the subscriber when the signal fails, as it does when
// the run has closed (TestMailboxDropsASubscriberWhoseRunClosed).
func (m *MailboxState) forward(ctx workflow.Context, s Subscriber, event map[string]any) bool {
	logger := workflow.GetLogger(ctx)
	err := workflow.SignalExternalWorkflow(ctx, s.Run, "", WaitEventSignal, WaitEvent{Step: s.Step, Event: event}).Get(ctx, nil)
	if err != nil {
		logger.Info("subscriber dropped", "run", s.Run, "step", s.Step, "error", err)
		m.unsubscribe(s)
		return false
	}
	logger.Info("event forwarded", "event", event["id"], "run", s.Run, "step", s.Step)
	return true
}

// expire drops events past retention and subscribers past their Until.
func (m *MailboxState) expire(now time.Time) {
	m.Events = slices.DeleteFunc(m.Events, func(b BufferedEvent) bool { return !now.Before(b.expiry(m.Retention)) })
	m.Subscribers = slices.DeleteFunc(m.Subscribers, func(s Subscriber) bool { return !now.Before(s.Until) })
}

// nextExpiry is when the next event or subscriber expires. The mailbox holds at least one.
func (m *MailboxState) nextExpiry() time.Time {
	var next []time.Time
	for _, b := range m.Events {
		next = append(next, b.expiry(m.Retention))
	}
	for _, s := range m.Subscribers {
		next = append(next, s.Until)
	}
	return slices.MinFunc(next, time.Time.Compare)
}
