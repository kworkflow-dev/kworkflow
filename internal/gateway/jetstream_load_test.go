//go:build load

package gateway

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
)

// Fifteen reconnects during one backlog, each with a message in hand, then each dispatch
// takes 6 seconds and succeeds. A redelivery means a message waited out its ack deadline
// while the gateway held it. It runs for about two minutes, longer than the deadline.
func TestJetStreamBusyReconnectsDoNotRedeliver(t *testing.T) {
	unavailable := counted(t, busName(t), "unavailable")
	starter := &fakeStarter{hold: make(chan struct{})}
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	const kicks, n = 15, 32
	for range n {
		b.publish("events.created", `{}`)
	}
	for i := range kicks {
		// Kick only once the last ack has landed. An ack in flight when the connection
		// drops is lost and redelivers its message, which is not what this test is about.
		require.Eventually(t, func() bool {
			info := b.consumer()
			return info != nil && info.AckFloor.Stream == uint64(i) && info.NumAckPending >= 1
		}, wait, tick, "the last ack landed and the next message in hand")
		b.kick()
		starter.hold <- struct{}{}
	}
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			// Well inside acceptTimeout, so no dispatch fails and is Nak'd.
			case <-time.After(6 * time.Second):
			}
			select {
			case starter.hold <- struct{}{}:
			case <-stop:
				return
			}
		}
	}()
	require.Eventually(t, func() bool {
		info := b.consumer()
		return info != nil && (info.NumRedelivered > 0 || info.AckFloor.Stream >= n)
	}, ackWait+time.Minute, 250*time.Millisecond, "every message settled or one redelivered")
	if naks := unavailable(); naks != 0 {
		t.Fatalf("%v dispatches timed out and were Nak'd, which redelivers them by design", naks)
	}
	if info := b.consumer(); info.NumRedelivered != 0 {
		t.Errorf("%d messages redelivered while the gateway held them", info.NumRedelivered)
	}
}

// A stall long enough for nats.go to report missed heartbeats, even at their default 30s, but
// shorter than the ack deadline, still delivers the message sent into it. Giving up on the
// inbox would leave that message to wait out the deadline.
func TestJetStreamLongStallDoesNotLoseAMessage(t *testing.T) {
	starter := &fakeStarter{}
	var proxy *linkProxy
	b := newBus(t, starter, func(s *v1alpha1.NATSSource) {
		proxy = newLinkProxy(t, strings.TrimPrefix(s.URL, "nats://"))
		s.URL = "nats://" + proxy.addr
	}, trigger("on-bus", busName(t), "review"))
	require.Eventually(t, func() bool {
		info := b.consumer()
		return info != nil && info.NumWaiting == 1
	}, wait, tick, "a pull")
	proxy.stall(45 * time.Second)
	b.publish("events.created", `{}`)
	require.Eventually(t, func() bool { return len(starter.snapshot()) == 1 }, 45*time.Second+wait, tick, "the message to start a run")
	if info := b.consumer(); info.Delivered.Consumer != 1 {
		t.Errorf("delivered %d times, want 1", info.Delivered.Consumer)
	}
}

// Long stalls with no disconnect, each long enough for nats.go to report missed heartbeats
// even at their default 30s, must not leave extra pulls waiting. Each would deliver one more message to
// wait behind the one in hand with its ack deadline running.
func TestJetStreamLongStallsDoNotPullAhead(t *testing.T) {
	starter := &fakeStarter{hold: make(chan struct{})}
	var proxy *linkProxy
	b := newBus(t, starter, func(s *v1alpha1.NATSSource) {
		proxy = newLinkProxy(t, strings.TrimPrefix(s.URL, "nats://"))
		s.URL = "nats://" + proxy.addr
	}, trigger("on-bus", busName(t), "review"))
	require.Eventually(t, func() bool {
		info := b.consumer()
		return info != nil && info.NumWaiting == 1
	}, wait, tick, "a pull")
	conn := b.gatewayConn()
	for range 2 {
		proxy.stall(36 * time.Second)
		time.Sleep(38 * time.Second)
	}
	require.Equal(t, conn, b.gatewayConn(), "the stalls must not reconnect")
	for range 4 {
		b.publish("events.created", `{}`)
	}
	require.Eventually(t, func() bool { return b.unacked() >= 1 }, wait, tick, "a message in hand")
	time.Sleep(500 * time.Millisecond) // time for any further delivery
	if got := b.unacked(); got != 1 {
		t.Fatalf("%d messages delivered and unacked, want 1 (%d pulls waiting)", got, b.consumer().NumWaiting)
	}
	close(starter.hold)
	b.settled(4)
}

// A second reconnect while the first one's drain waits on the message in hand must not
// leave the old inbox behind for a pull to deliver to. That happened in 4 of 20 runs
// before the fix, so the test tries eight times.
func TestJetStreamReconnectDuringADrainLosesNothing(t *testing.T) {
	for i := range 8 {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			starter := &fakeStarter{hold: make(chan struct{})}
			b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
			b.publish("events.created", `{}`)
			require.Eventually(t, func() bool { return b.unacked() == 1 }, wait, tick, "one message in hand")
			b.kick()
			time.Sleep(time.Second) // the drain is waiting on the message in hand
			b.kick()
			time.Sleep(500 * time.Millisecond)
			close(starter.hold)
			time.Sleep(time.Second) // the drain finishes
			for range 4 {
				b.publish("events.created", `{}`)
			}
			b.settled(5)
		})
	}
}

// The rate at which one source settles a backlog when every start succeeds at once.
func TestJetStreamThroughput(t *testing.T) {
	starter := &fakeStarter{hold: make(chan struct{})}
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	const n = 1000
	for range n {
		b.publish("events.created", `{}`)
	}
	require.Eventually(t, func() bool { return b.unacked() == 1 }, wait, tick, "one message in hand")
	start := time.Now()
	close(starter.hold)
	require.Eventually(t, func() bool {
		info := b.consumer()
		return info != nil && info.AckFloor.Stream >= n && info.NumAckPending == 0
	}, 2*time.Minute, 5*time.Millisecond, "every message settled")
	d := time.Since(start)
	t.Logf("%d messages settled in %s, %.0f msg/s", n, d.Round(time.Millisecond), n/d.Seconds())
}

// A message that settles during an outage whose reconnects are refused, after a reconnect
// started a drain, must not leave the next Consume queuing a pull for each missed heartbeat
// to send once the server is back. The outage outlasts two of them.
func TestJetStreamRefusedOutageDoesNotPullAhead(t *testing.T) {
	starter := &fakeStarter{hold: make(chan struct{})}
	var proxy *linkProxy
	b := newBus(t, starter, func(s *v1alpha1.NATSSource) {
		proxy = newLinkProxy(t, strings.TrimPrefix(s.URL, "nats://"))
		s.URL = "nats://" + proxy.addr
	}, trigger("on-bus", busName(t), "review"))
	defer close(starter.hold)
	b.publish("events.created", `{}`)
	require.Eventually(t, func() bool { return b.unacked() == 1 }, wait, tick, "one message in hand")
	b.kick()
	time.Sleep(time.Second)
	proxy.refuse()
	time.Sleep(500 * time.Millisecond)
	starter.hold <- struct{}{}
	for range 3 {
		b.publish("events.created", `{}`)
	}
	time.Sleep(65 * time.Second)
	proxy.heal()
	require.Eventually(t, func() bool { return b.unacked() == 1 }, wait, tick, "the next message in hand")
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); time.Sleep(tick) {
		if n := b.unacked(); n > 1 {
			t.Fatalf("unacked = %d after the outage, want 1", n)
		}
	}
}
