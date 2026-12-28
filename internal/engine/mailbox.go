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
	// Traceparent and Accepted are MailboxEvent's.
	Traceparent string    `json:",omitempty"`
	Accepted    time.Time `json:",omitzero"`
}

func (b BufferedEvent) expiry(fallback time.Duration) time.Time {
	return b.At.Add(cmp.Or(b.Retention, fallback))
}

// Subscriber is one run's waitEvent step. The mailbox drops it after Until, so a run that
// ended without unsubscribing is cleaned up. Execution is the run's Temporal run ID. A run
// that was reset has another one, and may have lost the events it got before.
type Subscriber struct {
	Run       string
	Step      string
	Until     time.Time
	Execution string
}

func (s Subscriber) same(x Subscriber) bool { return x.Run == s.Run && x.Step == s.Step }

// MailboxEvent is the event signal. Retention is the source's at accept time.
type MailboxEvent struct {
	Event     map[string]any
	Retention time.Duration
	// Traceparent is the span that sent the event, as a W3C traceparent.
	Traceparent string `json:",omitempty"`
	// Accepted is when the gateway accepted the event. Events can overtake each other after that.
	Accepted time.Time `json:",omitzero"`
}

// WaitEvent is what a mailbox forwards to a run: a new event, or all that it holds for a
// new subscriber.
type WaitEvent struct {
	Step   string
	Events []ForwardedEvent
}

type ForwardedEvent struct {
	Event map[string]any
	// Traceparent and Accepted are MailboxEvent's.
	Traceparent string    `json:",omitempty"`
	Accepted    time.Time `json:",omitzero"`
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
	id, _ := e.Event["id"].(string)
	outcome := "duplicate"
	if !slices.ContainsFunc(m.Events, func(b BufferedEvent) bool { return b.ID == id }) {
		outcome = "buffered"
		for _, s := range slices.Clone(m.Subscribers) {
			if m.forward(ctx, s, ForwardedEvent{Event: e.Event, Traceparent: e.Traceparent, Accepted: e.Accepted}) {
				outcome = "forwarded"
			}
		}
		data, _ := json.Marshal(e.Event)
		m.buffer(ctx, BufferedEvent{ID: id, At: workflow.Now(ctx), Retention: e.Retention, Size: len(data), Event: e.Event, Traceparent: e.Traceparent, Accepted: e.Accepted})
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
		i := m.soonestExpiring()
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

// subscribe adds a subscriber and forwards every buffered event to it in one signal, so its
// wait sees them together (TestAFirstVisitTakesWhatTheMailboxHeldOnTheDevServer). One that
// the mailbox has already got each of them, so a repeated subscribe only moves its Until
// (TestMailboxSendsASubscriberItHasNothingAgain). A repeated subscribe keeps the later Until,
// so a Subscribe that lands out of order with a shorter one doesn't drop the subscriber
// before the last wait times out (TestMailboxKeepsTheLaterUntilOfTwoSubscribes).
func (m *MailboxState) subscribe(ctx workflow.Context, s Subscriber) {
	m.expire(workflow.Now(ctx))
	known := slices.ContainsFunc(m.Subscribers, func(x Subscriber) bool { return s.same(x) && x.Execution == s.Execution })
	if i := slices.IndexFunc(m.Subscribers, s.same); i >= 0 && s.Until.Before(m.Subscribers[i].Until) {
		s.Until = m.Subscribers[i].Until
	}
	m.unsubscribe(s)
	m.Subscribers = append(m.Subscribers, s)
	if known || len(m.Events) == 0 {
		return
	}
	held := make([]ForwardedEvent, len(m.Events))
	for i, b := range m.Events {
		held[i] = ForwardedEvent{Event: b.Event, Traceparent: b.Traceparent, Accepted: b.Accepted}
	}
	m.forward(ctx, s, held...)
}

func (m *MailboxState) unsubscribe(s Subscriber) {
	m.Subscribers = slices.DeleteFunc(m.Subscribers, s.same)
}

// forward signals the run and drops the subscriber when the signal fails, as it does when
// the run has closed (TestMailboxDropsASubscriberWhoseRunClosed).
func (m *MailboxState) forward(ctx workflow.Context, s Subscriber, events ...ForwardedEvent) bool {
	logger := workflow.GetLogger(ctx)
	err := workflow.SignalExternalWorkflow(ctx, s.Run, "", WaitEventSignal, WaitEvent{Step: s.Step, Events: events}).Get(ctx, nil)
	if err != nil {
		logger.Info("subscriber dropped", "run", s.Run, "step", s.Step, "error", err)
		m.unsubscribe(s)
		return false
	}
	for _, e := range events {
		logger.Info("event forwarded", "event", e.Event["id"], "run", s.Run, "step", s.Step)
	}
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
