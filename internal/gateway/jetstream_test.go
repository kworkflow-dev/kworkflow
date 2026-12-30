package gateway

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	natstest "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	corev1 "k8s.io/api/core/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
)

// bus is an in-process NATS server with an EVENTS stream on events.> and a DEAD stream on
// dead.>, and the gateway consuming EVENTS through the nats EventSource busName.
type bus struct {
	t        *testing.T
	opts     *server.Options
	server   *server.Server
	js       jetstream.JetStream
	kube     ctrlclient.Client
	api      *kubeAPI
	starter  *fakeStarter
	shutdown context.CancelFunc
	done     <-chan struct{}
}

// busName is the EventSource's name. The event counters are per source, so parallel tests
// each need their own.
func busName(t *testing.T) string {
	name, _, _ := strings.Cut(strings.ToLower(t.Name()), "/")
	return name
}

func newBus(t *testing.T, starter *fakeStarter, mutate func(*v1alpha1.NATSSource), objects ...ctrlclient.Object) *bus {
	t.Helper()
	return newBusWith(t, nil, starter, mutate, objects...)
}

// newBusWith is newBus with setup applied to the server's options and the EVENTS stream
// before either starts. Changing them once the gateway consumes races inside nats-server
// v2.15.3.
func newBusWith(t *testing.T, setup func(*server.Options, *jetstream.StreamConfig), starter *fakeStarter, mutate func(*v1alpha1.NATSSource), objects ...ctrlclient.Object) *bus {
	t.Helper()
	opts := &server.Options{
		Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: t.TempDir(), NoSigs: true,
		// The test logs in as its own user, so changing the gateway's password doesn't lock it out.
		// A login with no credentials gets guest, who may do nothing.
		Users: []*server.User{
			{Username: "kw", Password: "nats-secret"},
			{Username: "test", Password: "test"},
			{Username: "guest", Password: "unused", Permissions: &server.Permissions{
				Publish: &server.SubjectPermission{Deny: []string{">"}}, Subscribe: &server.SubjectPermission{Deny: []string{">"}},
			}},
		},
		NoAuthUser: "guest",
	}
	events := jetstream.StreamConfig{Name: "EVENTS", Subjects: []string{"events.>"}}
	if setup != nil {
		setup(opts, &events)
	}
	srv := natstest.RunServer(opts)
	t.Cleanup(srv.Shutdown)
	conn, err := nats.Connect(srv.ClientURL(), nats.UserInfo("test", "test"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	for _, cfg := range []jetstream.StreamConfig{events, {Name: "DEAD", Subjects: []string{"dead.>"}}} {
		if _, err := js.CreateStream(t.Context(), cfg); err != nil {
			t.Fatal(err)
		}
	}
	spec := &v1alpha1.NATSSource{
		URL: srv.ClientURL(), Stream: "EVENTS", Consumer: "kw",
		CredentialsRef: &v1alpha1.LocalRef{Name: "nats"}, DeadLetterSubject: "dead.bus",
	}
	if mutate != nil {
		mutate(spec)
	}
	kube := newKube(t, append(objects,
		&corev1.Secret{
			Namespace: ns, Name: "nats", Annotations: map[string]string{v1alpha1.SharedWithAnnotation: busName(t) + ", slow, other"},
			Data: map[string][]byte{"username": []byte("kw"), "password": []byte("nats-secret")},
		},
		&v1alpha1.EventSource{Namespace: ns, Name: busName(t), Spec: v1alpha1.EventSourceSpec{NATS: spec}},
	)...)
	api := &kubeAPI{Client: kube}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		gw := &Gateway{Kube: api, Temporal: starter, Logger: slog.New(slog.DiscardHandler)}
		_ = (&Consumers{Gateway: gw, Status: kube.Status(), Namespaces: []string{ns}, Interval: 20 * time.Millisecond}).Run(ctx)
	}()
	t.Cleanup(func() { cancel(); <-done })
	return &bus{t: t, opts: opts, server: srv, js: js, kube: kube, api: api, starter: starter, shutdown: cancel, done: done}
}

// kubeAPI is the gateway's view of the fake API server. Like the real client, it fails a read
// whose context is done. secretReads, when set, answers the gateway's reads of Secrets.
// secretGets counts those reads. The gateway reads its Secret once for each NATS login.
type kubeAPI struct {
	ctrlclient.Client
	secretReads atomic.Pointer[func(context.Context) error]
	secretGets  atomic.Int32
}

func (k *kubeAPI) Get(ctx context.Context, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := obj.(*corev1.Secret); ok {
		k.secretGets.Add(1)
		if read := k.secretReads.Load(); read != nil {
			return (*read)(ctx)
		}
	}
	return k.Client.Get(ctx, key, obj, opts...)
}

// gatewayUser is the user the gateway's connection logged in as, or "" when it has none.
func (b *bus) gatewayUser() string {
	b.t.Helper()
	connz, err := b.server.Connz(&server.ConnzOptions{Username: true})
	require.NoError(b.t, err)
	for _, c := range connz.Conns {
		if strings.HasPrefix(c.Name, "kworkflow ") {
			return c.AuthorizedUser
		}
	}
	return ""
}

// gatewayConn is the server's ID for the gateway's connection, or 0 when it has none.
func (b *bus) gatewayConn() uint64 {
	b.t.Helper()
	connz, err := b.server.Connz(&server.ConnzOptions{})
	require.NoError(b.t, err)
	for _, c := range connz.Conns {
		if strings.HasPrefix(c.Name, "kworkflow ") {
			return c.Cid
		}
	}
	return 0
}

// kick closes the gateway's connection from the server side and waits for it to reconnect.
func (b *bus) kick() {
	b.t.Helper()
	old := b.gatewayConn()
	require.NoError(b.t, b.server.DisconnectClientByID(old))
	require.Eventually(b.t, func() bool {
		id := b.gatewayConn()
		return id != 0 && id != old
	}, wait, tick, "the gateway to reconnect")
}

// restartWith stops the server and starts it again with opts on the same port and store.
func (b *bus) restartWith(opts server.Options) {
	b.t.Helper()
	opts.Port = b.server.Addr().(*net.TCPAddr).Port
	b.server.Shutdown()
	b.server.WaitForShutdown()
	srv := natstest.RunServer(&opts)
	b.server = srv
	// The consumers stop before the server does, or Run waits acceptTimeout for their flush.
	b.t.Cleanup(func() {
		b.shutdown()
		<-b.done
		srv.Shutdown()
	})
}

// restart restarts the server, then waits for the gateway and the test's own connection to
// reconnect.
func (b *bus) restart() {
	b.t.Helper()
	b.restartWith(*b.opts)
	require.Eventually(b.t, func() bool { return b.server.NumClients() == 2 }, wait, tick, "both connections to reconnect")
}

// setPassword restarts the server with a new password for the gateway's user. A reload
// would race inside nats-server with the connection it rejects.
func (b *bus) setPassword(password string) {
	b.t.Helper()
	opts := *b.opts
	opts.Users = []*server.User{{Username: "kw", Password: password}}
	for _, u := range b.opts.Users {
		if u.Username != "kw" {
			opts.Users = append(opts.Users, u)
		}
	}
	b.restartWith(opts)
}

// setSecretPassword changes the password in the gateway's Secret.
func (b *bus) setSecretPassword(password string) {
	b.t.Helper()
	var secret corev1.Secret
	require.NoError(b.t, b.kube.Get(b.t.Context(), ctrlclient.ObjectKey{Namespace: ns, Name: "nats"}, &secret))
	secret.Data["password"] = []byte(password)
	require.NoError(b.t, b.kube.Update(b.t.Context(), &secret))
}

// unacked is the number of messages delivered to the gateway and not yet settled.
func (b *bus) unacked() int {
	b.t.Helper()
	if info := b.consumer(); info != nil {
		return info.NumAckPending
	}
	return -1
}

func (b *bus) publish(subject, body string, header ...string) {
	b.t.Helper()
	msg := nats.NewMsg(subject)
	msg.Data = []byte(body)
	for i := 0; i+1 < len(header); i += 2 {
		msg.Header.Set(header[i], header[i+1])
	}
	if _, err := b.js.PublishMsg(b.t.Context(), msg); err != nil {
		b.t.Fatal(err)
	}
}

func (b *bus) consumer() *jetstream.ConsumerInfo {
	b.t.Helper()
	c, err := b.js.Consumer(b.t.Context(), "EVENTS", "kw")
	if err != nil {
		return nil
	}
	info, err := c.Info(b.t.Context())
	if err != nil {
		return nil
	}
	return info
}

// settled waits until the consumer has acked or terminated every message up to seq.
func (b *bus) settled(seq uint64) {
	b.t.Helper()
	var last atomic.Pointer[jetstream.ConsumerInfo]
	if !assert.Eventually(b.t, func() bool {
		info := b.consumer()
		last.Store(info)
		return info != nil && info.AckFloor.Stream >= seq && info.NumAckPending == 0
	}, wait, tick) {
		b.t.Fatalf("messages up to %d not settled: consumer = %+v", seq, last.Load())
	}
}

// recorded waits for count to reach n. The gateway records a message's outcome after it
// settles the message, so a count read as soon as settled returns can be short.
func recorded(t *testing.T, count func() float64, n float64) {
	t.Helper()
	require.Eventually(t, func() bool { return count() >= n }, wait, tick, "the outcome recorded")
}

func (b *bus) deadLetters() []*jetstream.RawStreamMsg {
	b.t.Helper()
	stream, err := b.js.Stream(b.t.Context(), "DEAD")
	if err != nil {
		b.t.Fatal(err)
	}
	var msgs []*jetstream.RawStreamMsg
	for seq := uint64(1); ; seq++ {
		msg, err := stream.GetMsg(b.t.Context(), seq)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return msgs
		}
		if err != nil {
			b.t.Fatal(err)
		}
		msgs = append(msgs, msg)
	}
}

func (f *fakeStarter) snapshot() []start {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]start(nil), f.starts...)
}

// newHeldStarter holds each start past the gateway's accept deadline. At that deadline the gateway would hand the
// message back, and a test on a loaded machine can take longer than that before it releases the start.
func newHeldStarter(t *testing.T) *fakeStarter {
	return &fakeStarter{hold: make(chan struct{}), over: t.Context().Done()}
}

// awaitHeld waits on the starter, not on the server's NumAckPending, which counts a message
// before the gateway has it.
func (f *fakeStarter) awaitHeld(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool { return f.held.Load() >= 1 }, wait, tick, "a start held")
}

func (f *fakeStarter) release(t *testing.T) {
	t.Helper()
	select {
	case f.hold <- struct{}{}:
	case <-time.After(wait):
		t.Fatal("no start held to release")
	}
}

func (f *fakeStarter) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

const wait, tick = 15 * time.Second, 10 * time.Millisecond

func TestJetStreamMessagesAreAckedOnceTheirRunStarts(t *testing.T) {
	starter := &fakeStarter{}
	accepted := counted(t, busName(t), "accepted")
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review", func(s *v1alpha1.WorkflowTriggerSpec) {
		s.Filter = "event.type.startsWith('events.')"
	}))
	b.publish("events.created", `{"n":1}`)
	b.publish("events.ce", `{"specversion":"1.0","id":"c1","source":"billing","type":"events.paid","data":{"n":2}}`)
	b.publish("events.text", `hello`)
	b.settled(3)
	recorded(t, accepted, 3)

	starts := starter.snapshot()
	if len(starts) != 3 || accepted() != 3 {
		t.Fatalf("starts = %d, accepted = %v", len(starts), accepted())
	}
	want := []map[string]any{
		{"id": "EVENTS-1", "source": "EVENTS", "type": "events.created", "subject": "", "data": map[string]any{"n": float64(1)}},
		{"id": "billing\x00c1", "source": "billing", "type": "events.paid", "subject": "", "data": map[string]any{"n": float64(2)}},
		{"id": "EVENTS-3", "source": "EVENTS", "type": "events.text", "subject": "", "data": "hello"},
	}
	for i, w := range want {
		if got := starts[i].input.Target(0).Run.Event; !reflect.DeepEqual(got, w) {
			t.Errorf("message %d: event = %v, want %v", i+1, got, w)
		}
	}
	if info := b.consumer(); info.NumRedelivered != 0 || info.Delivered.Consumer != 3 {
		t.Errorf("each message should be delivered once: %+v", info)
	}
}

func TestJetStreamDuplicateAndNoMatchAreAcked(t *testing.T) {
	t.Run("duplicate", func(t *testing.T) {
		duplicate := counted(t, busName(t), "duplicate")
		b := newBus(t, &fakeStarter{err: serviceerror.NewWorkflowExecutionAlreadyStarted("exists", "", "")}, nil, trigger("on-bus", busName(t), "review"))
		b.publish("events.created", `{}`)
		b.settled(1)
		recorded(t, duplicate, 1)
		if duplicate() != 1 || b.consumer().Delivered.Consumer != 1 {
			t.Errorf("duplicate = %v, deliveries = %d", duplicate(), b.consumer().Delivered.Consumer)
		}
	})
	t.Run("no match", func(t *testing.T) {
		noMatch := counted(t, busName(t), "noMatch")
		starter := &fakeStarter{}
		b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "event.type == 'other'" }))
		b.publish("events.created", `{}`)
		b.settled(1)
		recorded(t, noMatch, 1)
		if noMatch() != 1 || len(starter.snapshot()) != 0 || b.consumer().Delivered.Consumer != 1 {
			t.Errorf("noMatch = %v, starts = %d, deliveries = %d", noMatch(), len(starter.snapshot()), b.consumer().Delivered.Consumer)
		}
	})
}

func TestJetStreamRedeliversThroughATemporalOutage(t *testing.T) {
	t.Parallel()
	unavailable := counted(t, busName(t), "unavailable")
	accepted := counted(t, busName(t), "accepted")
	starter := &fakeStarter{err: serviceerror.NewUnavailable("frontend down")}
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	b.publish("events.created", `{}`)
	require.Eventually(t, func() bool { return unavailable() == 1 }, wait, tick, "a nak")
	starter.fail(nil)
	b.settled(1)
	recorded(t, accepted, 1)
	if accepted() != 1 || len(starter.snapshot()) != 1 || b.consumer().Delivered.Consumer != 2 {
		t.Errorf("accepted = %v, starts = %d, deliveries = %d", accepted(), len(starter.snapshot()), b.consumer().Delivered.Consumer)
	}
	if dead := b.deadLetters(); len(dead) != 0 {
		t.Errorf("a redelivered message must not be dead-lettered: %+v", dead)
	}
}

// settledMsg records how settle answers a message.
type settledMsg struct {
	jetstream.Msg
	calls []string
}

func (m *settledMsg) NakWithDelay(time.Duration) error {
	m.calls = append(m.calls, "NakWithDelay")
	return nil
}

func (m *settledMsg) Term() error {
	m.calls = append(m.calls, "Term")
	return nil
}

// A failure that is not an outage, such as a lane overfill or a payload Temporal refuses,
// fails the same way on every delivery, so it gets maxDeliver deliveries.
func TestJetStreamDeadLettersAFailureThatIsNotAnOutage(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		delivered uint64
		want      string
	}{
		{"rejected on the first delivery", httpx.Error(http.StatusBadRequest, "bad"), 1, "Term"},
		{"lane overfill on delivery maxDeliver", httpx.Error(http.StatusServiceUnavailable, "the event's runs would overfill a concurrency lane"), 5, "Term"},
		{"invalid argument on delivery maxDeliver", serviceerror.NewInvalidArgument("payload too large"), 5, "Term"},
		{"unavailable before maxDeliver", serviceerror.NewUnavailable("frontend down"), 4, "NakWithDelay"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &natsConsumer{ctx: t.Context(), src: &v1alpha1.EventSource{Spec: v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{}}}}
			msg := &settledMsg{}
			meta := &jetstream.MsgMetadata{NumDelivered: tc.delivered, Timestamp: time.Now()}
			if _, err := c.settle(t.Context(), msg, meta, nil, tc.err, slog.New(slog.DiscardHandler)); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(msg.calls, []string{tc.want}) {
				t.Errorf("calls = %v, want [%s]", msg.calls, tc.want)
			}
		})
	}
}

// An outage failure whose stream info can't be read is redelivered before delivery
// maxDeliver, and on it when its source has no dead-letter subject or is stopping.
func TestJetStreamRedeliversAnOutageWhenStreamInfoFails(t *testing.T) {
	b := newBus(t, &fakeStarter{}, nil)
	for _, tc := range []struct {
		name, subject, stream string
		delivered             uint64
		stopped               bool
	}{
		{"stopped, without a dead-letter subject", "", "EVENTS", 5, true},
		{"stopped, with a dead-letter subject", "dead.bus", "EVENTS", 5, true},
		{"stream info unreadable before maxDeliver", "dead.bus", "MISSING", 4, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.stopped {
				cancel()
			}
			c := &natsConsumer{ctx: ctx, js: b.js, logger: slog.New(slog.DiscardHandler),
				src: &v1alpha1.EventSource{Spec: v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{DeadLetterSubject: tc.subject}}}}
			msg := &bodyMsg{}
			meta := &jetstream.MsgMetadata{Stream: tc.stream, NumDelivered: tc.delivered, Timestamp: time.Now()}
			if _, err := c.settle(ctx, msg, meta, nil, serviceerror.NewUnavailable("frontend down"), slog.New(slog.DiscardHandler)); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(msg.calls, []string{"NakWithDelay"}) {
				t.Errorf("calls = %v, want [NakWithDelay]", msg.calls)
			}
		})
	}
}

// bodyMsg is a settledMsg that a dead-letter publish can read.
type bodyMsg struct{ settledMsg }

func (*bodyMsg) Data() []byte         { return []byte("{}") }
func (*bodyMsg) Headers() nats.Header { return nats.Header{} }
func (*bodyMsg) Subject() string      { return "events.created" }

// A Temporal outage that outlasts maxDeliver deliveries must not drop the events sent
// during it.
func TestJetStreamRedeliversAnOutagePastMaxDeliver(t *testing.T) {
	t.Parallel()
	b := newBus(t, &fakeStarter{err: serviceerror.NewUnavailable("frontend down")}, func(s *v1alpha1.NATSSource) { s.MaxDeliver = 1 }, trigger("on-bus", busName(t), "review"))
	b.publish("events.created", `{}`)
	require.Eventually(t, func() bool { info := b.consumer(); return info != nil && info.Delivered.Consumer >= 2 }, wait, tick, "a second delivery")
	if len(b.deadLetters()) != 0 {
		t.Error("an event that failed in an outage was dead-lettered")
	}
}

func TestJetStreamDeadLettersAnOutageInTime(t *testing.T) {
	shortenOutageRetry(t)
	b := newBus(t, &fakeStarter{err: serviceerror.NewUnavailable("frontend down")}, func(s *v1alpha1.NATSSource) { s.MaxDeliver = 1 }, trigger("on-bus", busName(t), "review"))
	b.publish("events.created", `{}`)
	require.Eventually(t, func() bool { return len(b.deadLetters()) == 1 }, wait, tick, "a dead letter")
	if got := b.deadLetters()[0].Header.Get("Kw-Error"); got != "frontend down" {
		t.Errorf("Kw-Error = %q", got)
	}
}

// A stream whose MaxAge would delete the message before the outage limit must not lose it
// without a dead letter.
func TestJetStreamDeadLettersAnOutageBeforeTheStreamsMaxAge(t *testing.T) {
	t.Parallel()
	b := newBusWith(t, func(_ *server.Options, events *jetstream.StreamConfig) {
		events.MaxAge, events.Duplicates = 12*time.Second, 5*time.Second
	}, &fakeStarter{err: serviceerror.NewUnavailable("frontend down")}, nil, trigger("on-bus", busName(t), "review"))
	b.publish("events.created", `{}`)
	require.Eventually(t, func() bool { return len(b.deadLetters()) == 1 }, wait, tick, "a dead letter")
	if got := b.deadLetters()[0].Header.Get("Kw-Error"); got != "frontend down" {
		t.Errorf("Kw-Error = %q", got)
	}
}

// In an outage, a message past half its stream's MaxAge goes to the dead letters on its first failure.
func TestJetStreamDeadLettersAnOldMessageOnItsFirstOutageFailure(t *testing.T) {
	b := newBusWith(t, func(_ *server.Options, events *jetstream.StreamConfig) { events.MaxAge = time.Hour }, &fakeStarter{}, nil)
	c := &natsConsumer{ctx: t.Context(), js: b.js, logger: slog.New(slog.DiscardHandler),
		src: &v1alpha1.EventSource{Spec: v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{DeadLetterSubject: "dead.bus"}}}}
	for age, want := range map[time.Duration]string{25 * time.Minute: "NakWithDelay", 35 * time.Minute: "Term"} {
		msg := &bodyMsg{}
		meta := &jetstream.MsgMetadata{Stream: "EVENTS", NumDelivered: 1, Timestamp: time.Now().Add(-age)}
		_, err := c.settle(t.Context(), msg, meta, nil, serviceerror.NewUnavailable("frontend down"), slog.New(slog.DiscardHandler))
		require.NoError(t, err)
		require.Equal(t, []string{want}, msg.calls, "a message %s old", age)
	}
	require.Len(t, b.deadLetters(), 1)
}

// A login that can't read the stream's info dead-letters an outage failure at maxDeliver,
// before the stream's MaxAge deletes the message.
func TestJetStreamDeadLettersAnOutageAtMaxDeliverWithoutStreamInfo(t *testing.T) {
	t.Parallel()
	b := newBusWith(t, func(opts *server.Options, events *jetstream.StreamConfig) {
		events.MaxAge, events.Duplicates = 10*time.Second, 5*time.Second
		opts.Users[0].Permissions = &server.Permissions{Publish: &server.SubjectPermission{Deny: []string{"$JS.API.STREAM.INFO.>"}}}
	}, &fakeStarter{err: serviceerror.NewUnavailable("frontend down")}, func(s *v1alpha1.NATSSource) { s.MaxDeliver = 2 }, trigger("on-bus", busName(t), "review"))
	b.publish("events.created", `{}`)
	require.Eventually(t, func() bool { return len(b.deadLetters()) == 1 }, wait, tick, "a dead letter")
}

// shortenOutageRetry makes an outage failure due for the dead letters on its second attempt.
func shortenOutageRetry(t *testing.T) {
	old := outageRetry
	outageRetry = time.Nanosecond
	t.Cleanup(func() { outageRetry = old })
}

func TestJetStreamDeadLettersAndTerminates(t *testing.T) {
	t.Run("malformed CloudEvent", func(t *testing.T) {
		lettered := counted(t, busName(t), "dead_lettered")
		starter := &fakeStarter{}
		b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
		body := `{"specversion":"1.0","id":"x"}`
		b.publish("events.bad", body, "Trace", "abc", "Nats-Msg-Id", "m1")
		b.settled(1)
		recorded(t, lettered, 1)
		dead := b.deadLetters()
		if len(dead) != 1 || string(dead[0].Data) != body {
			t.Fatalf("dead letters = %+v", dead)
		}
		h := dead[0].Header
		if !strings.Contains(h.Get("Kw-Error"), "id, source and type are required") ||
			h.Get("Kw-Stream") != "EVENTS" || h.Get("Kw-Sequence") != "1" || h.Get("Kw-Subject") != "events.bad" ||
			h.Get("Trace") != "abc" || h.Get("Nats-Msg-Id") != "" {
			t.Errorf("headers = %v", h)
		}
		if lettered() != 1 || len(starter.snapshot()) != 0 || b.consumer().Delivered.Consumer != 1 {
			t.Errorf("dead-lettered = %v, starts = %d, deliveries = %d", lettered(), len(starter.snapshot()), b.consumer().Delivered.Consumer)
		}
	})
	t.Run("out of deliveries", func(t *testing.T) {
		lettered := counted(t, busName(t), "dead_lettered")
		b := newBus(t, &fakeStarter{err: errors.New("start refused")}, func(s *v1alpha1.NATSSource) { s.MaxDeliver = 1 }, trigger("on-bus", busName(t), "review"))
		b.publish("events.created", `{}`)
		b.settled(1)
		recorded(t, lettered, 1)
		dead := b.deadLetters()
		if len(dead) != 1 || dead[0].Header.Get("Kw-Error") != "start refused" {
			t.Fatalf("dead letters = %+v", dead)
		}
		if lettered() != 1 || b.consumer().Delivered.Consumer != 1 {
			t.Errorf("dead-lettered = %v, deliveries = %d", lettered(), b.consumer().Delivered.Consumer)
		}
	})
	t.Run("terminated without a dead-letter subject", func(t *testing.T) {
		dropped := counted(t, busName(t), "dropped")
		b := newBus(t, &fakeStarter{}, func(s *v1alpha1.NATSSource) { s.DeadLetterSubject = "" }, trigger("on-bus", busName(t), "review"))
		b.publish("events.bad", `{"specversion":"1.0"}`)
		b.settled(1)
		recorded(t, dropped, 1)
		if dead := b.deadLetters(); dropped() != 1 || b.consumer().Delivered.Consumer != 1 || len(dead) != 0 {
			t.Errorf("dropped = %v, deliveries = %d, dead letters = %+v", dropped(), b.consumer().Delivered.Consumer, dead)
		}
	})
	t.Run("kept when the dead letter can't be published", func(t *testing.T) {
		unavailable := counted(t, busName(t), "unavailable")
		lettered := counted(t, busName(t), "dead_lettered")
		b := newBus(t, &fakeStarter{}, func(s *v1alpha1.NATSSource) { s.DeadLetterSubject = "nowhere.bus" }, trigger("on-bus", busName(t), "review"))
		b.publish("events.bad", `{"specversion":"1.0"}`)
		require.Eventually(t, func() bool { return unavailable() == 1 }, wait, tick, "a nak")
		if info := b.consumer(); lettered() != 0 || info.AckFloor.Stream != 0 {
			t.Errorf("dead-lettered = %v, ack floor = %d", lettered(), info.AckFloor.Stream)
		}
	})
}

// A message can take a dispatch and a dead-letter publish of acceptTimeout each, and a
// reconnect while it is in hand can pull one more to wait behind it. A shorter deadline
// redelivers a message while the gateway still holds it.
func TestJetStreamAckDeadlineCoversAMessage(t *testing.T) {
	t.Parallel()
	b := newBus(t, &fakeStarter{}, nil)
	require.Eventually(t, func() bool { return b.consumer() != nil }, wait, tick, "the consumer")
	if got, want := b.consumer().Config.AckWait, 4*acceptTimeout; got < want {
		t.Errorf("ack wait = %s, want at least %s", got, want)
	}
}

// A message Nak'd with a delay doesn't hold up the ones published after it.
func TestJetStreamNakedMessagesDoNotHoldUpOthers(t *testing.T) {
	t.Parallel()
	starter := &fakeStarter{refuse: func(in engine.DispatchInput) error {
		if in.EventID != "EVENTS-5" {
			return errors.New("connection refused")
		}
		return nil
	}}
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	for range 5 {
		b.publish("events.created", `{}`)
	}
	require.Eventually(t, func() bool { return len(starter.snapshot()) > 0 }, wait, tick, "a run for EVENTS-5 while the first four keep failing")
}

// A reconnect while a message is in hand can pull one more to wait behind it, but no more,
// and reconnects must not add up: once that settles the gateway holds one again.
func TestJetStreamReconnectsDoNotPullAhead(t *testing.T) {
	t.Parallel()
	starter := newHeldStarter(t)
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	for range 7 {
		b.publish("events.created", `{}`)
	}
	for i := range 3 {
		// Kick only once the last ack has landed. An ack in flight when the connection drops
		// is lost and redelivers its message, which is not what this test is about.
		require.Eventually(t, func() bool {
			info := b.consumer()
			return info != nil && info.AckFloor.Stream == uint64(2*i) && info.NumAckPending == 1
		}, wait, tick, "the last ack landed and one message in hand")
		starter.awaitHeld(t)
		b.kick()
		time.Sleep(500 * time.Millisecond) // time for a pull to land
		if got := b.unacked(); got > 2 {
			t.Fatalf("after reconnect %d: %d messages delivered and unacked, want at most 2", i+1, got)
		}
		starter.release(t)
		starter.release(t)
	}
	close(starter.hold)
	b.settled(7)
	if info := b.consumer(); info.NumRedelivered != 0 || len(starter.snapshot()) != 7 {
		t.Errorf("redelivered = %d, starts = %d", info.NumRedelivered, len(starter.snapshot()))
	}
}

// A reconnect while idle must not leave a second pull waiting. Each would deliver one more
// message to wait behind the first.
func TestJetStreamIdleReconnectsLeaveOnePull(t *testing.T) {
	t.Parallel()
	starter := newHeldStarter(t)
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	require.Eventually(t, func() bool {
		info := b.consumer()
		return info != nil && info.NumWaiting == 1
	}, wait, tick, "a pull")
	for i := range 3 {
		b.kick()
		time.Sleep(300 * time.Millisecond) // time for a pull to land
		if got := b.consumer().NumWaiting; got > 1 {
			t.Fatalf("after reconnect %d: %d pulls waiting, want at most 1", i+1, got)
		}
	}
	for range 4 {
		b.publish("events.created", `{}`)
	}
	require.Eventually(t, func() bool { return b.unacked() == 1 }, wait, tick, "one message in hand")
	time.Sleep(500 * time.Millisecond) // time for any further delivery
	if got := b.unacked(); got != 1 {
		t.Fatalf("%d messages delivered and unacked, want 1", got)
	}
	close(starter.hold)
	b.settled(4)
}

// The message in hand during a server restart settles once, and the next one flows.
func TestJetStreamSurvivesAServerRestart(t *testing.T) {
	t.Parallel()
	starter := newHeldStarter(t)
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	b.publish("events.created", `{}`)
	starter.awaitHeld(t)
	b.restart()
	starter.release(t)
	b.publish("events.created", `{}`)
	starter.release(t)
	b.settled(2)
	if info := b.consumer(); info.NumRedelivered != 0 || len(starter.snapshot()) != 2 {
		t.Errorf("redelivered = %d, starts = %d", info.NumRedelivered, len(starter.snapshot()))
	}
}

// Two reconnects while a message is in hand, then it settles while the network is down. Its
// ack, held while the gateway reconnects, lands once the network is back instead of the
// message waiting out the ack deadline.
func TestJetStreamAckDuringAnOutageLandsAfterIt(t *testing.T) {
	t.Parallel()
	starter := newHeldStarter(t)
	accepted := counted(t, busName(t), "accepted")
	var proxy *linkProxy
	b := newBus(t, starter, func(s *v1alpha1.NATSSource) {
		proxy = newLinkProxy(t, strings.TrimPrefix(s.URL, "nats://"))
		s.URL = "nats://" + proxy.addr
	}, trigger("on-bus", busName(t), "review"))
	b.publish("events.created", `{}`)
	starter.awaitHeld(t)
	b.kick()
	time.Sleep(time.Second)
	b.kick()
	time.Sleep(500 * time.Millisecond)
	proxy.cut()
	proxy.reconnecting(t)
	starter.release(t)
	recorded(t, accepted, 1)
	proxy.heal()
	b.settled(1)
}

// A source stopped with a message in hand, which then settles while the network is down.
// Its ack lands once the network is back.
func TestJetStreamAckAfterAStopDuringAnOutageLandsAfterIt(t *testing.T) {
	t.Parallel()
	starter := newHeldStarter(t)
	accepted := counted(t, busName(t), "accepted")
	var proxy *linkProxy
	b := newBus(t, starter, func(s *v1alpha1.NATSSource) {
		proxy = newLinkProxy(t, strings.TrimPrefix(s.URL, "nats://"))
		s.URL = "nats://" + proxy.addr
	}, trigger("on-bus", busName(t), "review"))
	b.publish("events.created", `{}`)
	starter.awaitHeld(t)
	require.NoError(t, b.kube.Delete(t.Context(), &v1alpha1.EventSource{Namespace: ns, Name: busName(t)}))
	time.Sleep(500 * time.Millisecond)
	proxy.cut()
	proxy.reconnecting(t)
	starter.release(t)
	recorded(t, accepted, 1)
	proxy.heal()
	b.settled(1)
}

// Two reconnects while a message is in hand, then the server's bytes stall as it settles,
// and the next message is published into the stall. It starts a run once the stall ends.
// Sent to an inbox the gateway had dropped while the server still sent to it, it would wait
// out the ack deadline instead. Nothing may read consumer info between the reconnects and
// the publish: that makes the server drop pulls whose inbox is gone, which hides the loss.
func TestJetStreamReconnectsWithAMessageInHandLoseNothing(t *testing.T) {
	t.Parallel()
	starter := newHeldStarter(t)
	accepted := counted(t, busName(t), "accepted")
	var proxy *linkProxy
	b := newBus(t, starter, func(s *v1alpha1.NATSSource) {
		proxy = newLinkProxy(t, strings.TrimPrefix(s.URL, "nats://"))
		s.URL = "nats://" + proxy.addr
	}, trigger("on-bus", busName(t), "review"))
	b.publish("events.created", `{}`)
	starter.awaitHeld(t)
	b.kick()
	time.Sleep(time.Second)
	b.kick()
	time.Sleep(500 * time.Millisecond)
	const stall = 8 * time.Second
	proxy.stall(stall)
	close(starter.hold)
	recorded(t, accepted, 1)
	b.publish("events.created", `{}`)
	require.Eventually(t, func() bool { return len(starter.snapshot()) == 2 }, stall+wait, tick, "the second message to start a run")
}

// Deleting the durable consumer on the server ends the gateway's, which then recreates it.
func TestJetStreamRecreatesADeletedConsumer(t *testing.T) {
	t.Parallel()
	starter := &fakeStarter{}
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	require.Eventually(t, func() bool {
		info := b.consumer()
		return info != nil && info.NumWaiting == 1
	}, wait, tick, "a pull")
	require.NoError(t, b.js.DeleteConsumer(t.Context(), "EVENTS", "kw"))
	require.Eventually(t, func() bool { return b.consumer() != nil }, wait, tick, "the consumer recreated")
	b.publish("events.created", `{}`)
	b.settled(1)
	if len(starter.snapshot()) != 1 {
		t.Errorf("starts = %d", len(starter.snapshot()))
	}
}

// Deleted with a message in hand, the consumer has no pull waiting to be told. The next
// pull finds no consumer to answer it, and the gateway recreates it.
func TestJetStreamRecreatesAConsumerDeletedMidMessage(t *testing.T) {
	t.Parallel()
	starter := newHeldStarter(t)
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	b.publish("events.created", `{}`)
	starter.awaitHeld(t)
	require.NoError(t, b.js.DeleteConsumer(t.Context(), "EVENTS", "kw"))
	close(starter.hold)
	require.Eventually(t, func() bool { return b.consumer() != nil }, wait, tick, "the consumer recreated")
	b.publish("events.created", `{}`)
	b.settled(2)
}

// Deleted while the gateway is reconnecting, the consumer is recreated too.
func TestJetStreamRecreatesAConsumerDeletedDuringAReconnect(t *testing.T) {
	t.Parallel()
	starter := &fakeStarter{}
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	require.Eventually(t, func() bool {
		info := b.consumer()
		return info != nil && info.NumWaiting == 1
	}, wait, tick, "a pull")
	old := b.gatewayConn()
	require.NoError(t, b.server.DisconnectClientByID(old))
	require.NoError(t, b.js.DeleteConsumer(t.Context(), "EVENTS", "kw"))
	require.Eventually(t, func() bool { return b.consumer() != nil }, wait, tick, "the consumer recreated")
	b.publish("events.created", `{}`)
	b.settled(1)
}

// A login the server rejects, as when its password changes, is retried, and the gateway logs in
// once the password works again.
func TestJetStreamLogsInAgainOnceThePasswordWorks(t *testing.T) {
	t.Parallel()
	starter := &fakeStarter{}
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	require.Eventually(t, func() bool { return b.gatewayConn() != 0 }, wait, tick, "the consumer to connect")
	logins := b.api.secretGets.Load()
	b.setPassword("rotated")
	require.Eventually(t, func() bool { return b.api.secretGets.Load() >= logins+2 }, wait, tick, "two failed logins")
	b.setPassword("nats-secret")
	require.Eventually(t, func() bool { return b.consumer() != nil }, wait, tick, "the test's connection to reconnect")
	b.publish("events.created", `{}`)
	require.Eventually(t, func() bool { return len(starter.snapshot()) == 1 }, wait, tick, "the message to start a run")
}

// A password change with a message in hand: the server takes the new password, the message
// settles, and then the Secret takes it too. The ack lands once the gateway logs in with it,
// instead of the message waiting out the ack deadline.
func TestJetStreamAckAfterAPasswordChangeLands(t *testing.T) {
	t.Parallel()
	starter := newHeldStarter(t)
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	b.publish("events.created", `{}`)
	starter.awaitHeld(t)
	logins := b.api.secretGets.Load()
	b.setPassword("rotated")
	require.Eventually(t, func() bool { return b.api.secretGets.Load() >= logins+2 }, wait, tick, "two failed logins")
	starter.release(t)
	b.setSecretPassword("rotated")
	b.settled(1)
	close(starter.hold)
	b.publish("events.created", `{}`)
	b.settled(2)
	if info := b.consumer(); info.NumRedelivered != 0 || len(starter.snapshot()) != 2 {
		t.Errorf("redelivered = %d, starts = %d", info.NumRedelivered, len(starter.snapshot()))
	}
}

// A reconnect while the Secret can't be read or used, with a message in hand, logs in with
// the credentials last read. The NATS password never changed, so the ack lands, and the
// gateway never logs in without credentials.
func TestJetStreamLogsInWithTheLastCredentialsWhenTheSecretIsUnreadable(t *testing.T) {
	t.Parallel()
	for name, unreadable := range map[string]func(*bus){
		"the API server is down": func(b *bus) {
			down := func(context.Context) error { return errors.New("the API server is unavailable") }
			b.api.secretReads.Store(&down)
		},
		"the read hangs": func(b *bus) {
			hang := func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			}
			b.api.secretReads.Store(&hang)
		},
		"the Secret is deleted": func(b *bus) {
			require.NoError(t, b.kube.Delete(t.Context(), &corev1.Secret{Namespace: ns, Name: "nats"}))
		},
		"the Secret is no longer shared with the source": func(b *bus) {
			var secret corev1.Secret
			require.NoError(t, b.kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: ns, Name: "nats"}, &secret))
			secret.Annotations = nil
			require.NoError(t, b.kube.Update(t.Context(), &secret))
		},
		"the Secret is emptied": func(b *bus) {
			var secret corev1.Secret
			require.NoError(t, b.kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: ns, Name: "nats"}, &secret))
			secret.Data = nil
			require.NoError(t, b.kube.Update(t.Context(), &secret))
		},
		"the Secret switches to a creds key": func(b *bus) {
			account, _ := nkeys.CreateAccount()
			user, _ := nkeys.CreateUser()
			var secret corev1.Secret
			require.NoError(t, b.kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: ns, Name: "nats"}, &secret))
			secret.Data = map[string][]byte{"creds": userCreds(account, user)}
			require.NoError(t, b.kube.Update(t.Context(), &secret))
		},
	} {
		t.Run(name, func(t *testing.T) {
			starter := newHeldStarter(t)
			b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
			b.publish("events.created", `{}`)
			starter.awaitHeld(t)
			unreadable(b)
			b.kick()
			close(starter.hold)
			b.settled(1)
			if user := b.gatewayUser(); user != "kw" {
				t.Errorf("logged in as %q, want kw", user)
			}
		})
	}
}

// The server shuts down while a message settles during a network outage. The ack lands once
// the network is back, and Consumers.Run returns only after it does, so the process doesn't
// exit first.
func TestJetStreamAckAfterAShutdownDuringAnOutageLands(t *testing.T) {
	t.Parallel()
	starter := newHeldStarter(t)
	accepted := counted(t, busName(t), "accepted")
	var proxy *linkProxy
	b := newBus(t, starter, func(s *v1alpha1.NATSSource) {
		proxy = newLinkProxy(t, strings.TrimPrefix(s.URL, "nats://"))
		s.URL = "nats://" + proxy.addr
	}, trigger("on-bus", busName(t), "review"))
	b.publish("events.created", `{}`)
	starter.awaitHeld(t)
	proxy.cut()
	proxy.reconnecting(t)
	starter.release(t)
	recorded(t, accepted, 1)
	b.shutdown()
	proxy.heal()
	select {
	case <-b.done:
	case <-time.After(wait):
		t.Fatal("Consumers.Run did not return")
	}
	require.Zero(t, b.unacked(), "Consumers.Run returned before the ack landed")
}

// At shutdown with NATS unreachable, Run gives up on the flush after acceptTimeout rather
// than the ack deadline, so the process can exit before Kubernetes kills it.
func TestJetStreamShutdownDoesNotWaitOutAnUnreachableServer(t *testing.T) {
	t.Parallel()
	var proxy *linkProxy
	b := newBus(t, &fakeStarter{}, func(s *v1alpha1.NATSSource) {
		proxy = newLinkProxy(t, strings.TrimPrefix(s.URL, "nats://"))
		s.URL = "nats://" + proxy.addr
	}, trigger("on-bus", busName(t), "review"))
	require.Eventually(t, func() bool { info := b.consumer(); return info != nil && info.NumWaiting > 0 }, wait, tick, "a pull waiting")
	proxy.cut()
	proxy.reconnecting(t)
	b.shutdown()
	select {
	case <-b.done:
	case <-time.After(wait):
		t.Fatal("Consumers.Run waited out the ack deadline")
	}
	proxy.heal()
}

// A shutdown cancels the start in hand, and a real Temporal client reports that as
// *serviceerror.Canceled. The message is redelivered, not terminated, even on delivery
// maxDeliver and without a dead-letter subject.
func TestJetStreamShutdownDuringAStartRedeliversTheMessage(t *testing.T) {
	for _, subject := range []string{"", "dead.bus"} {
		t.Run("dead-letter subject "+cmp.Or(subject, "none"), func(t *testing.T) {
			temporal, front := hungTemporal(t)
			unavailable, dropped, lettered := counted(t, busName(t), "unavailable"), counted(t, busName(t), "dropped"), counted(t, busName(t), "dead_lettered")
			b := newBus(t, &fakeStarter{temporal: temporal}, func(s *v1alpha1.NATSSource) {
				s.MaxDeliver = 1
				s.DeadLetterSubject = subject
			}, trigger("on-bus", busName(t), "review"))
			b.publish("events.created", `{}`)
			require.Eventually(t, func() bool { return front.starts.Load() == 1 }, wait, tick, "the start reaches Temporal")
			b.shutdown()
			require.Eventually(t, func() bool { return unavailable()+dropped()+lettered() == 1 }, wait, tick, "the message settled")
			require.Zero(t, dropped()+lettered(), "the message was terminated")
			require.Empty(t, b.deadLetters())
		})
	}
}

// A Secret with a creds file logs in with it, again after a reconnect, and with a rotated
// creds file once the Secret changes.
func TestJetStreamLogsInWithACredsFile(t *testing.T) {
	t.Parallel()
	operator, _ := nkeys.CreateOperator()
	operatorClaims := must(jwt.DecodeOperatorClaims(must(jwt.NewOperatorClaims(must(operator.PublicKey())).Encode(operator))))
	account, _ := nkeys.CreateAccount()
	accountClaims := jwt.NewAccountClaims(must(account.PublicKey()))
	accountClaims.Limits.JetStreamLimits = jwt.JetStreamLimits{MemoryStorage: -1, DiskStorage: -1, Streams: -1, Consumer: -1}
	system, _ := nkeys.CreateAccount()
	resolver := &server.MemAccResolver{}
	require.NoError(t, resolver.Store(must(account.PublicKey()), must(accountClaims.Encode(operator))))
	require.NoError(t, resolver.Store(must(system.PublicKey()), must(jwt.NewAccountClaims(must(system.PublicKey())).Encode(operator))))
	srv := natstest.RunServer(&server.Options{
		Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: t.TempDir(), NoSigs: true,
		TrustedOperators: []*jwt.OperatorClaims{operatorClaims}, AccountResolver: resolver, SystemAccount: must(system.PublicKey()),
	})
	t.Cleanup(srv.Shutdown)
	user, _ := nkeys.CreateUser()
	creds := userCreds(account, user)

	conn, err := nats.Connect(srv.ClientURL(), nats.UserCredentialBytes(creds))
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	js := must(jetstream.New(conn))
	_, err = js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "EVENTS", Subjects: []string{"events.>"}})
	require.NoError(t, err)
	starter := &fakeStarter{}
	b := &bus{t: t, server: srv, js: js, starter: starter}
	kube := newKube(t,
		&corev1.Secret{Namespace: ns, Name: "nats", Annotations: map[string]string{v1alpha1.SharedWithAnnotation: busName(t)}, Data: map[string][]byte{"creds": creds}},
		&v1alpha1.EventSource{Namespace: ns, Name: busName(t), Spec: v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{
			URL: srv.ClientURL(), Stream: "EVENTS", Consumer: "kw", CredentialsRef: &v1alpha1.LocalRef{Name: "nats"},
		}}},
		trigger("on-bus", busName(t), "review"),
	)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		gw := &Gateway{Kube: kube, Temporal: starter, Logger: slog.New(slog.DiscardHandler)}
		_ = (&Consumers{Gateway: gw, Status: kube.Status(), Namespaces: []string{ns}, Interval: 20 * time.Millisecond}).Run(ctx)
	}()
	t.Cleanup(func() { cancel(); <-done })

	require.Eventually(t, func() bool { return b.gatewayConn() != 0 }, wait, tick, "the consumer to connect")
	b.publish("events.created", `{}`)
	b.settled(1)
	b.kick()
	b.publish("events.created", `{}`)
	b.settled(2)

	setCreds := func(creds []byte) {
		var secret corev1.Secret
		require.NoError(t, kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: ns, Name: "nats"}, &secret))
		secret.Data["creds"] = creds
		require.NoError(t, kube.Update(t.Context(), &secret))
	}
	rotated, _ := nkeys.CreateUser()
	rotatedCreds := userCreds(account, rotated)
	loggedInAsRotated := func(msg string) {
		require.Eventually(t, func() bool { return b.gatewayUser() == must(rotated.PublicKey()) }, wait, tick, msg)
	}
	setCreds(rotatedCreds)
	b.kick()
	loggedInAsRotated("the gateway to log in with the rotated creds")

	// A creds key without a usable creds file leaves the gateway logging in with the last one.
	// It never sends a seed as its JWT.
	other, _ := nkeys.CreateUser()
	seed := must(rotated.Seed())
	for name, creds := range map[string][]byte{
		"not a creds file":   []byte("not a creds file"),
		"a bare seed":        seed,
		"a seed block only":  rotatedCreds[strings.Index(string(rotatedCreds), "-----BEGIN USER NKEY SEED"):],
		"another user's JWT": []byte(strings.Replace(string(userCreds(account, other)), string(must(other.Seed())), string(seed), 1)),
		"an account seed":    must(account.Seed()),
	} {
		setCreds(creds)
		b.kick()
		loggedInAsRotated(name)
	}
	b.publish("events.created", `{}`)
	b.settled(3)
}

// userCreds is a creds file for user, signed by account.
func userCreds(account, user nkeys.KeyPair) []byte {
	return must(jwt.FormatUserConfig(must(jwt.NewUserClaims(must(user.PublicKey())).Encode(account)), must(user.Seed())))
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// linkProxy forwards the gateway's connection to the server. stall holds the server's
// bytes for a while without closing either side, as a stalled network path does. cut drops
// the connection and refuses new ones until heal, as a network outage does. refused counts
// the connections it refused.
type linkProxy struct {
	addr    string
	target  string
	gate    sync.RWMutex
	mu      sync.Mutex
	ln      net.Listener
	conns   []net.Conn
	down    bool
	refused atomic.Int32
}

func newLinkProxy(t *testing.T, target string) *linkProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &linkProxy{addr: ln.Addr().String(), target: target, ln: ln}
	t.Cleanup(func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.ln != nil {
			_ = p.ln.Close()
		}
	})
	go p.serve(ln)
	return p
}

func (p *linkProxy) serve(ln net.Listener) {
	for {
		client, err := ln.Accept()
		if err != nil {
			return
		}
		server, err := net.Dial("tcp", p.target)
		if err != nil {
			_ = client.Close()
			continue
		}
		p.mu.Lock()
		if p.down {
			p.refused.Add(1)
			_ = client.Close()
			_ = server.Close()
		} else {
			p.conns = append(p.conns, client, server)
			go dribble(server, client)
			go p.forward(client, server)
		}
		p.mu.Unlock()
	}
}

// dribble forwards the gateway's bytes a line at a time, a little apart, so that commands
// the gateway wrote together reach the server in separate reads, as over a network.
func dribble(dst, src net.Conn) {
	defer dst.Close()
	r := bufio.NewReader(src)
	for {
		line, err := r.ReadBytes('\n')
		if _, werr := dst.Write(line); werr != nil || err != nil {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func (p *linkProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = true
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

// refuse cuts the link and stops listening, so reconnects are refused as when nothing
// listens on the server's port.
func (p *linkProxy) refuse() {
	p.cut()
	p.mu.Lock()
	defer p.mu.Unlock()
	_ = p.ln.Close()
	p.ln = nil
}

// reconnecting waits for the gateway to try to reconnect through the cut link. Until it
// does, an ack goes into the connection the cut closed and is lost.
func (p *linkProxy) reconnecting(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool { return p.refused.Load() > 0 }, wait, tick, "the gateway to reconnect")
}

func (p *linkProxy) heal() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = false
	if p.ln == nil {
		ln, err := net.Listen("tcp", p.addr)
		if err != nil {
			panic(err)
		}
		p.ln = ln
		go p.serve(ln)
	}
}

func (p *linkProxy) forward(dst, src net.Conn) {
	defer dst.Close()
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		p.gate.RLock()
		_, werr := dst.Write(buf[:n])
		p.gate.RUnlock()
		if err != nil || werr != nil {
			return
		}
	}
}

func (p *linkProxy) stall(d time.Duration) {
	p.gate.Lock()
	time.AfterFunc(d, p.gate.Unlock)
}

// A message the server sends while the connection stalls, with no disconnect, starts a run
// once the stall ends instead of waiting out the ack deadline.
func TestJetStreamStallDoesNotLoseAMessage(t *testing.T) {
	t.Parallel()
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
	proxy.stall(5 * time.Second)
	b.publish("events.created", `{}`)
	require.Eventually(t, func() bool { return len(starter.snapshot()) == 1 }, wait, tick, "the message to start a run")
}

// A source stopped mid-stream settles every message it was sent. One sent to an inbox it
// had already dropped would wait out the ack deadline.
func TestJetStreamStoppingMidStreamSettlesEveryMessage(t *testing.T) {
	starter := &fakeStarter{}
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	src := &v1alpha1.EventSource{}
	require.NoError(t, b.kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: ns, Name: busName(t)}, src))
	const restarts, burst = 12, 10
	var published sync.WaitGroup
	for range restarts {
		require.Eventually(t, func() bool { return b.server.NumClients() == 2 }, wait, tick, "the consumer to connect")
		published.Go(func() {
			for range burst {
				b.publish("events.created", `{}`)
				time.Sleep(2 * time.Millisecond)
			}
		})
		require.NoError(t, b.kube.Delete(t.Context(), &v1alpha1.EventSource{Namespace: ns, Name: busName(t)}))
		require.Eventually(t, func() bool { return b.server.NumClients() == 1 }, wait, tick, "the consumer to disconnect")
		require.NoError(t, b.kube.Create(t.Context(), &v1alpha1.EventSource{Namespace: ns, Name: busName(t), Spec: src.Spec}))
	}
	published.Wait()
	b.settled(restarts * burst)
}

// Stopping a source waits for the message in hand to settle, but not inline: the other
// sources start meanwhile.
func TestStoppingASourceDoesNotHoldUpAnother(t *testing.T) {
	t.Parallel()
	starter := newHeldStarter(t)
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	b.publish("events.created", `{}`)
	starter.awaitHeld(t)
	require.NoError(t, b.kube.Delete(t.Context(), &v1alpha1.EventSource{Namespace: ns, Name: busName(t)}))
	require.NoError(t, b.kube.Create(t.Context(), &v1alpha1.EventSource{Namespace: ns, Name: "other", Spec: v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{
		URL: b.server.ClientURL(), Stream: "EVENTS", Consumer: "other", CredentialsRef: &v1alpha1.LocalRef{Name: "nats"},
	}}}))
	require.Eventually(t, func() bool {
		_, err := b.js.Consumer(t.Context(), "EVENTS", "other")
		return err == nil
	}, wait, tick, "the other source to start")
	if starter.held.Load() != 1 {
		t.Error("the other source started only once the first one's message settled")
	}
}

// A source whose first Secret read hangs gives up on it, so the other sources still start.
func TestAHungSecretReadDoesNotHoldUpAnotherSource(t *testing.T) {
	t.Parallel()
	b := newBus(t, &fakeStarter{}, nil)
	require.Eventually(t, func() bool { return b.gatewayConn() != 0 }, wait, tick, "the consumer to connect")
	// Only the first read hangs, so once it gives up the next pass starts both sources.
	reading := make(chan struct{})
	hang := func(ctx context.Context) error {
		b.api.secretReads.Store(nil)
		close(reading)
		<-ctx.Done()
		return ctx.Err()
	}
	b.api.secretReads.Store(&hang)
	create := func(name string) {
		require.NoError(t, b.kube.Create(t.Context(), &v1alpha1.EventSource{Namespace: ns, Name: name, Spec: v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{
			URL: b.server.ClientURL(), Stream: "EVENTS", Consumer: name, CredentialsRef: &v1alpha1.LocalRef{Name: "nats"},
		}}}))
	}
	create("slow")
	<-reading
	create("other")
	require.Eventually(t, func() bool {
		_, err := b.js.Consumer(t.Context(), "EVENTS", "other")
		return err == nil
	}, wait, tick, "the other source to start")
}

func TestDeletingTheEventSourceStopsItsConsumer(t *testing.T) {
	t.Parallel()
	starter := &fakeStarter{}
	b := newBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	// The test's own connection is one client, and the consumer's is the other.
	require.Eventually(t, func() bool { return b.server.NumClients() == 2 }, wait, tick, "the consumer to connect")
	if err := b.kube.Delete(t.Context(), &v1alpha1.EventSource{Namespace: ns, Name: busName(t)}); err != nil {
		t.Fatal(err)
	}
	require.Eventually(t, func() bool { return b.server.NumClients() == 1 }, wait, tick, "the consumer to disconnect")
	b.publish("events.created", `{}`)
	time.Sleep(200 * time.Millisecond)
	if info := b.consumer(); info.NumPending != 1 || len(starter.snapshot()) != 0 {
		t.Errorf("pending = %d, starts = %d", info.NumPending, len(starter.snapshot()))
	}
}
