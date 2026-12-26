package gateway

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/api/serviceerror"
	corev1 "k8s.io/api/core/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
)

// kafkaBus is an in-process Kafka cluster with one-partition topics events and dead, and
// the gateway consuming events through the kafka EventSource busName as group kw.
type kafkaBus struct {
	t       *testing.T
	cluster *kfake.Cluster
	client  *kgo.Client
	kube    ctrlclient.Client
	starter *fakeStarter
	stop    func()
}

func newKafkaBus(t *testing.T, starter *fakeStarter, mutate func(*v1alpha1.KafkaSource), objects ...ctrlclient.Object) *kafkaBus {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.SeedTopics(1, "events", "dead"), kfake.EnableSASL(), kfake.Superuser("SCRAM-SHA-512", "kw", "kafka-secret"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	client, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...),
		kgo.SASL(scram.Auth{User: "kw", Pass: "kafka-secret"}.AsSha512Mechanism()),
		kgo.ConsumeTopics("dead"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	spec := &v1alpha1.KafkaSource{
		Brokers: cluster.ListenAddrs(), Topic: "events", Group: "kw",
		CredentialsRef: &v1alpha1.LocalRef{Name: "kafka"}, DeadLetterTopic: "dead",
	}
	if mutate != nil {
		mutate(spec)
	}
	kube := newKube(t, append(objects,
		&corev1.Secret{
			Namespace: ns, Name: "kafka", Annotations: map[string]string{v1alpha1.SharedWithAnnotation: busName(t)},
			Data: map[string][]byte{"username": []byte("kw"), "password": []byte("kafka-secret")},
		},
		&v1alpha1.EventSource{Namespace: ns, Name: busName(t), Spec: v1alpha1.EventSourceSpec{Kafka: spec}},
	)...)
	b := &kafkaBus{t: t, cluster: cluster, client: client, kube: kube, starter: starter}
	b.start()
	t.Cleanup(func() { b.stop() })
	return b
}

// start runs the server's consumers until stop.
func (b *kafkaBus) start() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		gw := &Gateway{Kube: b.kube, Temporal: b.starter, Logger: slog.New(slog.DiscardHandler)}
		_ = (&Consumers{Gateway: gw, Status: b.kube.Status(), Namespaces: []string{ns}, Interval: 20 * time.Millisecond}).Run(ctx)
	}()
	b.stop = func() { cancel(); <-done }
}

func (b *kafkaBus) produce(body string, header ...string) {
	b.t.Helper()
	b.produceAt(time.Time{}, body, header...)
}

// produceAt produces with the record timestamp at, or the time of the produce if at is zero.
func (b *kafkaBus) produceAt(at time.Time, body string, header ...string) {
	b.t.Helper()
	r := &kgo.Record{Topic: "events", Value: []byte(body), Timestamp: at}
	for i := 0; i+1 < len(header); i += 2 {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: header[i], Value: []byte(header[i+1])})
	}
	if err := b.client.ProduceSync(b.t.Context(), r).FirstErr(); err != nil {
		b.t.Fatal(err)
	}
}

// committed is the group's committed offset on events, or -1 without a commit.
func (b *kafkaBus) committed() int64 {
	info := b.cluster.GroupInfo("kw")
	if info == nil {
		return -1
	}
	c, ok := info.Commits["events"][0]
	if !ok {
		return -1
	}
	return c.Offset
}

// settled waits until the group has committed every message before offset.
func (b *kafkaBus) settled(offset int64) {
	b.t.Helper()
	require.Eventually(b.t, func() bool { return b.committed() >= offset }, wait, tick, "messages committed")
}

// deadLetters reads the n messages on dead.
func (b *kafkaBus) deadLetters(n int) []*kgo.Record {
	b.t.Helper()
	var out []*kgo.Record
	ctx, cancel := context.WithTimeout(b.t.Context(), wait)
	defer cancel()
	for len(out) < n {
		fetches := b.client.PollFetches(ctx)
		if ctx.Err() != nil {
			b.t.Fatalf("dead letters: got %d of %d", len(out), n)
		}
		out = append(out, fetches.Records()...)
	}
	return out
}

// reaches waits for a counter, which a message's outcome reaches just after its commit.
func reaches(t *testing.T, counter func() float64, want float64) {
	t.Helper()
	require.Eventually(t, func() bool { return counter() == want }, wait, tick, "counter reaches %v", want)
}

func header(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func TestKafkaMessagesAreCommittedOnceTheirRunStarts(t *testing.T) {
	starter := &fakeStarter{}
	accepted := counted(t, busName(t), "accepted")
	b := newKafkaBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	b.produce(`{"n":1}`)
	b.produce(`{"specversion":"1.0","id":"c1","source":"billing","type":"events.paid","data":{"n":2}}`)
	b.produce(`{"n":3}`, "ce_specversion", "1.0", "ce_id", "c2", "ce_source", "shop", "ce_type", "order.created", "ce_subject", "o-3", "ce_initiator", "svc")
	b.produce(`hello`)
	b.settled(4)

	reaches(t, accepted, 4)
	starts := starter.snapshot()
	if len(starts) != 4 {
		t.Fatalf("starts = %d", len(starts))
	}
	want := []map[string]any{
		{"id": "events-0-0", "source": "events", "type": "events", "subject": "", "data": map[string]any{"n": float64(1)}},
		{"id": "billing\x00c1", "source": "billing", "type": "events.paid", "subject": "", "data": map[string]any{"n": float64(2)}},
		{"id": "shop\x00c2", "source": "shop", "type": "order.created", "subject": "o-3", "data": map[string]any{"n": float64(3)}},
		{"id": "events-0-3", "source": "events", "type": "events", "subject": "", "data": "hello"},
	}
	for i, w := range want {
		if got := starts[i].input.Target(0).Run.Event; !reflect.DeepEqual(got, w) {
			t.Errorf("message %d: event = %v, want %v", i, got, w)
		}
	}
	if got := starts[2].input.Target(0).Run.Initiator; got != "svc" {
		t.Errorf("binary-mode initiator = %q", got)
	}
}

func TestAKafkaMessageTheServerCantStartEndsItsSpanAsAnError(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(tp) })
	starter := &fakeStarter{err: serviceerror.NewUnavailable("frontend down")}
	b := newKafkaBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	b.produce(`{"n":1}`)

	var first sdktrace.ReadOnlySpan
	require.Eventually(t, func() bool {
		for _, s := range rec.Ended() {
			if s.Name() == "kafka message" {
				first = s
				return true
			}
		}
		return false
	}, wait, tick, "a kafka message span")
	wantEventAttributes(t, first, busName(t), OutcomeUnavailable)
	if first.Status().Code != codes.Error {
		t.Errorf("status = %v, want Error for an outcome of unavailable", first.Status())
	}
	starter.fail(nil)
	b.settled(1)
}

func TestAKafkaMessageIsASpanThatParentsTheStart(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(tp) })
	starter := &fakeStarter{}
	b := newKafkaBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	b.produce(`{"n":1}`)
	b.settled(1)

	var spans []sdktrace.ReadOnlySpan
	require.Eventually(t, func() bool {
		spans = slices.DeleteFunc(rec.Ended(), func(s sdktrace.ReadOnlySpan) bool { return s.Name() != "kafka message" })
		return len(spans) == 1
	}, wait, tick, "one kafka message span")
	if spans[0].SpanKind() != trace.SpanKindConsumer {
		t.Errorf("kind = %v", spans[0].SpanKind())
	}
	if starter.snapshot()[0].span.TraceID() != spans[0].SpanContext().TraceID() {
		t.Error("the dispatch start is not in the message's trace")
	}
	wantEventAttributes(t, spans[0], busName(t), OutcomeAccepted)
}

func TestKafkaDuplicateAndNoMatchAreCommitted(t *testing.T) {
	t.Run("duplicate", func(t *testing.T) {
		duplicate := counted(t, busName(t), "duplicate")
		b := newKafkaBus(t, &fakeStarter{err: serviceerror.NewWorkflowExecutionAlreadyStarted("exists", "", "")}, nil, trigger("on-bus", busName(t), "review"))
		b.produce(`{}`)
		b.settled(1)
		reaches(t, duplicate, 1)
	})
	t.Run("no match", func(t *testing.T) {
		noMatch := counted(t, busName(t), "noMatch")
		starter := &fakeStarter{}
		b := newKafkaBus(t, starter, nil, trigger("on-bus", busName(t), "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "event.type == 'other'" }))
		b.produce(`{}`)
		b.settled(1)
		reaches(t, noMatch, 1)
		if len(starter.snapshot()) != 0 {
			t.Errorf("starts = %d", len(starter.snapshot()))
		}
	})
}

func TestKafkaRetriesThroughATemporalOutage(t *testing.T) {
	t.Parallel()
	unavailable := counted(t, busName(t), "unavailable")
	accepted := counted(t, busName(t), "accepted")
	starter := &fakeStarter{err: serviceerror.NewUnavailable("frontend down")}
	b := newKafkaBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	// Both messages arrive in one poll.
	b.stop()
	b.produce(`{"n":1}`)
	b.produce(`{"n":2}`)
	b.start()
	require.Eventually(t, func() bool { return unavailable() == 1 }, wait, tick, "a failed attempt")
	// The partition waits out its delay instead of moving on to the second message.
	time.Sleep(time.Second)
	if unavailable() != 1 || b.committed() != -1 {
		t.Fatalf("during the delay: unavailable = %v, committed = %d", unavailable(), b.committed())
	}
	starter.fail(nil)
	b.settled(2)
	reaches(t, accepted, 2)
	if starts := starter.snapshot(); len(starts) != 2 || starts[0].input.EventID != "events-0-0" || starts[1].input.EventID != "events-0-1" {
		t.Errorf("starts = %+v", starts)
	}
}

// A Temporal outage that outlasts maxDeliver attempts must not drop the events sent during
// it.
func TestKafkaRetriesAnUnavailableEventPastMaxDeliver(t *testing.T) {
	t.Parallel()
	unavailable := counted(t, busName(t), "unavailable")
	lettered := counted(t, busName(t), "dead_lettered")
	b := newKafkaBus(t, &fakeStarter{err: serviceerror.NewUnavailable("frontend down")}, func(s *v1alpha1.KafkaSource) { s.MaxDeliver = 1 }, trigger("on-bus", busName(t), "review"))
	// A producer may set no timestamp (-1), or any other. The outage limit must not read it.
	b.produceAt(time.UnixMilli(-1), `{}`)
	require.Eventually(t, func() bool { return unavailable() >= 2 }, wait, tick, "a second attempt")
	if lettered() != 0 || b.committed() != -1 {
		t.Errorf("dead-lettered = %v, committed = %d", lettered(), b.committed())
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if dead := b.client.PollFetches(ctx).Records(); len(dead) != 0 {
		t.Errorf("dead letters = %d", len(dead))
	}
}

// A shutdown cancels the start in hand, and a real Temporal client reports that as
// *serviceerror.Canceled. The message stays uncommitted for the next owner, even on attempt
// maxDeliver and without a dead-letter topic.
func TestKafkaShutdownDuringAStartLeavesTheMessageUncommitted(t *testing.T) {
	for _, topic := range []string{"", "dead"} {
		t.Run("dead-letter topic "+cmp.Or(topic, "none"), func(t *testing.T) {
			temporal, front := hungTemporal(t)
			unavailable := counted(t, busName(t), "unavailable")
			b := newKafkaBus(t, &fakeStarter{temporal: temporal}, func(s *v1alpha1.KafkaSource) {
				s.MaxDeliver = 1
				s.DeadLetterTopic = topic
			}, trigger("on-bus", busName(t), "review"))
			b.produce(`{}`)
			require.Eventually(t, func() bool { return front.starts.Load() == 1 }, wait, tick, "the start reaches Temporal")
			b.stop()
			require.Equal(t, 1.0, unavailable(), "the message failed as unavailable")
			require.EqualValues(t, -1, b.committed(), "the message was committed")
		})
	}
}

// An outage still ends in the dead letters, even for a message timestamped in the future.
func TestKafkaDeadLettersAnOutageAfterTheLimit(t *testing.T) {
	shortenOutageRetry(t)
	b := newKafkaBus(t, &fakeStarter{err: serviceerror.NewUnavailable("frontend down")}, func(s *v1alpha1.KafkaSource) { s.MaxDeliver = 1 }, trigger("on-bus", busName(t), "review"))
	b.produceAt(time.Now().AddDate(10, 0, 0), `{}`)
	b.settled(1)
	if dead := b.deadLetters(1); header(dead[0], "kw-error") != "frontend down" {
		t.Errorf("headers = %v", dead[0].Headers)
	}
}

func TestKafkaDeadLettersAndCommits(t *testing.T) {
	t.Parallel()
	t.Run("malformed CloudEvent", func(t *testing.T) {
		lettered := counted(t, busName(t), "dead_lettered")
		starter := &fakeStarter{}
		b := newKafkaBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
		body := `{"specversion":"1.0","id":"x"}`
		b.produce(body, "trace", "abc")
		b.settled(1)
		dead := b.deadLetters(1)
		if string(dead[0].Value) != body {
			t.Fatalf("dead letter = %s", dead[0].Value)
		}
		if !strings.Contains(header(dead[0], "kw-error"), "id, source and type are required") ||
			header(dead[0], "kw-topic") != "events" || header(dead[0], "kw-partition") != "0" ||
			header(dead[0], "kw-offset") != "0" || header(dead[0], "trace") != "abc" {
			t.Errorf("headers = %v", dead[0].Headers)
		}
		reaches(t, lettered, 1)
		if len(starter.snapshot()) != 0 {
			t.Errorf("starts = %d", len(starter.snapshot()))
		}
	})
	t.Run("binary-mode CloudEvent without a source", func(t *testing.T) {
		b := newKafkaBus(t, &fakeStarter{}, nil, trigger("on-bus", busName(t), "review"))
		b.produce(`{}`, "ce_specversion", "1.0", "ce_id", "c1", "ce_type", "t")
		b.settled(1)
		if dead := b.deadLetters(1); !strings.Contains(header(dead[0], "kw-error"), "id, source and type are required") {
			t.Errorf("headers = %v", dead[0].Headers)
		}
	})
	t.Run("out of attempts", func(t *testing.T) {
		lettered := counted(t, busName(t), "dead_lettered")
		b := newKafkaBus(t, &fakeStarter{err: errors.New("start refused")}, func(s *v1alpha1.KafkaSource) { s.MaxDeliver = 1 }, trigger("on-bus", busName(t), "review"))
		b.produce(`{}`)
		b.settled(1)
		if dead := b.deadLetters(1); header(dead[0], "kw-error") != "start refused" {
			t.Errorf("headers = %v", dead[0].Headers)
		}
		reaches(t, lettered, 1)
	})
	t.Run("kept when the dead letter can't be written", func(t *testing.T) {
		unavailable := counted(t, busName(t), "unavailable")
		lettered := counted(t, busName(t), "dead_lettered")
		b := newKafkaBus(t, &fakeStarter{}, func(s *v1alpha1.KafkaSource) { s.DeadLetterTopic = "missing" }, trigger("on-bus", busName(t), "review"))
		b.produce(`{"specversion":"1.0"}`)
		reaches(t, unavailable, 1)
		if lettered() != 0 || b.committed() != -1 {
			t.Errorf("dead-lettered = %v, committed = %d", lettered(), b.committed())
		}
	})
	t.Run("dropped without a dead-letter topic", func(t *testing.T) {
		dropped := counted(t, busName(t), "dropped")
		b := newKafkaBus(t, &fakeStarter{}, func(s *v1alpha1.KafkaSource) { s.DeadLetterTopic = "" }, trigger("on-bus", busName(t), "review"))
		b.produce(`{"specversion":"1.0"}`)
		b.settled(1)
		reaches(t, dropped, 1)
	})
}

// A consumer that stops mid-retry leaves the failed message uncommitted, so the next one
// starts there and not before.
func TestKafkaRestartResumesFromTheCommittedOffset(t *testing.T) {
	unavailable := counted(t, busName(t), "unavailable")
	starter := &fakeStarter{}
	b := newKafkaBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	b.produce(`{"n":1}`)
	b.settled(1)
	starter.fail(errors.New("connection refused"))
	b.produce(`{"n":2}`)
	require.Eventually(t, func() bool { return unavailable() == 1 }, wait, tick, "a failed attempt")
	b.stop()
	starter.fail(nil)
	b.produce(`{"n":3}`)
	b.start()
	b.settled(3)
	var ids []string
	for _, s := range starter.snapshot() {
		ids = append(ids, s.input.EventID)
	}
	if want := []string{"events-0-0", "events-0-1", "events-0-2"}; !reflect.DeepEqual(ids, want) {
		t.Errorf("events = %v, want %v", ids, want)
	}
}

// A record from an aborted transaction never happened, so it must start no run. Exactly-once
// producers such as Kafka Streams or Debezium abort and retry.
func TestKafkaSkipsRecordsFromAbortedTransactions(t *testing.T) {
	starter := &fakeStarter{}
	b := newKafkaBus(t, starter, nil, trigger("on-bus", busName(t), "review"))
	tx, err := kgo.NewClient(kgo.SeedBrokers(b.cluster.ListenAddrs()...),
		kgo.SASL(scram.Auth{User: "kw", Pass: "kafka-secret"}.AsSha512Mechanism()), kgo.TransactionalID("orders-tx"))
	require.NoError(t, err)
	t.Cleanup(tx.Close)
	require.NoError(t, tx.BeginTransaction())
	require.NoError(t, tx.ProduceSync(t.Context(), &kgo.Record{Topic: "events", Value: []byte(`{"aborted":true}`)}).FirstErr())
	require.NoError(t, tx.EndTransaction(t.Context(), kgo.TryAbort))
	b.produce(`{"committed":true}`)

	require.Eventually(t, func() bool { return len(starter.snapshot()) >= 1 }, wait, tick)
	time.Sleep(time.Second)
	starts := starter.snapshot()
	require.Len(t, starts, 1)
	require.Equal(t, map[string]any{"committed": true}, starts[0].input.Target(0).Run.Event["data"])
}

// A topic that doesn't exist fails the start, so the server logs it on every pass instead
// of consuming nothing in silence.
func TestKafkaMissingTopicFailsToStart(t *testing.T) {
	b := newKafkaBus(t, &fakeStarter{}, nil)
	src := &v1alpha1.EventSource{Namespace: ns, Name: busName(t), Spec: v1alpha1.EventSourceSpec{Kafka: &v1alpha1.KafkaSource{
		Brokers: b.cluster.ListenAddrs(), Topic: "evnets", Group: "typo", CredentialsRef: &v1alpha1.LocalRef{Name: "kafka"},
	}}}
	gw := &Gateway{Kube: b.kube, Logger: slog.New(slog.DiscardHandler)}
	_, err := gw.newKafkaConsumer(t.Context(), src)
	require.ErrorContains(t, err, "evnets")
}

// Each mechanism a source can name authenticates against a broker that offers only that
// mechanism, and a mismatch fails the start.
func TestKafkaSASLMechanisms(t *testing.T) {
	start := func(broker string, mechanism v1alpha1.SASLMechanism) error {
		cluster, err := kfake.NewCluster(kfake.SeedTopics(1, "events"), kfake.EnableSASL(), kfake.Superuser(broker, "kw", "kafka-secret"))
		require.NoError(t, err)
		defer cluster.Close()
		kube := newKube(t, &corev1.Secret{Namespace: ns, Name: "kafka", Annotations: map[string]string{v1alpha1.SharedWithAnnotation: busName(t)}, Data: map[string][]byte{"username": []byte("kw"), "password": []byte("kafka-secret")}})
		gw := &Gateway{Kube: kube, Logger: slog.New(slog.DiscardHandler)}
		c, err := gw.newKafkaConsumer(t.Context(), &v1alpha1.EventSource{Namespace: ns, Name: busName(t), Spec: v1alpha1.EventSourceSpec{Kafka: &v1alpha1.KafkaSource{
			Brokers: cluster.ListenAddrs(), Topic: "events", Group: "kw",
			CredentialsRef: &v1alpha1.LocalRef{Name: "kafka"}, SASLMechanism: mechanism,
		}}})
		if err == nil {
			c.stop()
		}
		return err
	}
	for broker, mechanism := range map[string]v1alpha1.SASLMechanism{
		"PLAIN": v1alpha1.SASLPlain, "SCRAM-SHA-256": v1alpha1.SASLScramSHA256, "SCRAM-SHA-512": v1alpha1.SASLScramSHA512,
	} {
		require.NoError(t, start(broker, mechanism), broker)
	}
	require.NoError(t, start("SCRAM-SHA-512", ""), "the default is SCRAM-SHA-512")
	require.Error(t, start("PLAIN", v1alpha1.SASLScramSHA512), "a mechanism the broker doesn't offer")
}

func TestOneTriggerStartsARunForEachSourcesEventWithTheSameID(t *testing.T) {
	kafka := func(name, broker string) *v1alpha1.EventSource {
		return &v1alpha1.EventSource{Namespace: ns, Name: name, Spec: v1alpha1.EventSourceSpec{Kafka: &v1alpha1.KafkaSource{Brokers: []string{broker}, Topic: "orders", Group: "kw"}}}
	}
	east, west := kafka("east", "east:9092"), kafka("west", "west:9092")
	trig := trigger("orders", "east", "review", func(s *v1alpha1.WorkflowTriggerSpec) {
		s.Sources = append(s.Sources, v1alpha1.TriggerSource{EventSourceRef: &v1alpha1.LocalRef{Name: "west"}})
	})
	starter := &fakeStarter{}
	g := &Gateway{Kube: newKube(t, east, west, trig), Temporal: starter, Logger: slog.New(slog.DiscardHandler)}
	for _, src := range []*v1alpha1.EventSource{east, west, east} {
		ev, err := kafkaEvent(&kgo.Record{Topic: "orders", Partition: 0, Offset: 5, Value: []byte(`{"order":"` + src.Name + `"}`)})
		require.NoError(t, err)
		_, err = g.dispatch(t.Context(), src, ev)
		require.NoError(t, err)
	}
	require.Len(t, starter.starts, 3)
	run := func(i int) string { return starter.starts[i].input.Targets[0].WorkflowID }
	require.NotEqual(t, run(0), run(1), "orders-0-5 from two sources must be two runs")
	require.Equal(t, run(0), run(2), "orders-0-5 from one source must be one run")
}

func TestAKafkaConsumerNoticesThatNoBrokerAnswers(t *testing.T) {
	t.Parallel()
	cluster, err := kfake.NewCluster(kfake.SeedTopics(1, "events"))
	require.NoError(t, err)
	t.Cleanup(cluster.Close)
	c, err := (&Gateway{Logger: slog.New(slog.DiscardHandler)}).newKafkaConsumer(t.Context(), &v1alpha1.EventSource{
		Namespace: ns, Name: busName(t), Spec: v1alpha1.EventSourceSpec{Kafka: &v1alpha1.KafkaSource{Brokers: cluster.ListenAddrs(), Topic: "events", Group: "kw"}}})
	require.NoError(t, err)
	t.Cleanup(c.stop)
	require.NoError(t, c.check(t.Context()))
	cluster.Close()
	require.Error(t, c.check(t.Context()))
}
