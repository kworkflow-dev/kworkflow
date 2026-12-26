package gateway

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
)

// Messages are handled one at a time, so the last of a polled batch waits for the others. A
// small batch bounds that wait.
const pullBatch = 4

type kafkaConsumer struct {
	ctx     context.Context
	gateway *Gateway
	logger  *slog.Logger
	src     *v1alpha1.EventSource
	client  *kgo.Client
	cancel  context.CancelFunc
	done    chan struct{}
	// attempts counts the failed attempts at each partition's oldest unsettled message. Only
	// the poll loop touches it.
	attempts map[int32]attempt
}

type attempt struct {
	offset int64
	n      int
}

func (g *Gateway) newKafkaConsumer(ctx context.Context, src *v1alpha1.EventSource) (*kafkaConsumer, error) {
	spec := src.Spec.Kafka
	opts := []kgo.Opt{
		kgo.SeedBrokers(spec.Brokers...),
		kgo.ClientID("kworkflow"),
		kgo.ConsumerGroup(spec.Group),
		kgo.ConsumeTopics(spec.Topic),
		kgo.DisableAutoCommit(),
		// A record from an aborted transaction never happened, so it must start no run.
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		// A rebalance waits for the polled batch to settle, so every commit is for a
		// partition this member still owns. Each message can take a dispatch, a dead-letter
		// produce and a commit of acceptTimeout each, so the timeout covers a whole batch.
		kgo.BlockRebalanceOnPoll(),
		kgo.RebalanceTimeout(pullBatch*3*acceptTimeout + 30*time.Second),
	}
	if spec.TLS {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{}))
	}
	if ref := spec.CredentialsRef; ref != nil {
		data, err := g.credentials(ctx, src, ref.Name)
		if err != nil {
			return nil, err
		}
		user, pass := string(data["username"]), string(data["password"])
		var mechanism sasl.Mechanism
		switch spec.SASLMechanism {
		case v1alpha1.SASLPlain:
			mechanism = plain.Auth{User: user, Pass: pass}.AsMechanism()
		case v1alpha1.SASLScramSHA256:
			mechanism = scram.Auth{User: user, Pass: pass}.AsSha256Mechanism()
		default:
			mechanism = scram.Auth{User: user, Pass: pass}.AsSha512Mechanism()
		}
		opts = append(opts, kgo.SASL(mechanism))
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	// The client connects lazily, so check the brokers and credentials now.
	ping, cancel := context.WithTimeout(ctx, acceptTimeout)
	defer cancel()
	if err := client.Ping(ping); err != nil {
		client.Close()
		return nil, fmt.Errorf("brokers %v: %w", spec.Brokers, err)
	}
	// A missing topic would otherwise consume nothing and say nothing.
	if err := topicExists(ping, client, spec.Topic); err != nil {
		client.Close()
		return nil, err
	}
	// stop cancels polling. The server's shutdown does not, so a consumer it stops is not
	// mistaken for a failed one and restarted.
	poll, stop := context.WithCancel(context.WithoutCancel(ctx))
	c := &kafkaConsumer{
		ctx:      ctx,
		gateway:  g,
		logger:   g.Logger.With("namespace", src.Namespace, "source", src.Name, "topic", spec.Topic),
		src:      src,
		client:   client,
		cancel:   stop,
		done:     make(chan struct{}),
		attempts: map[int32]attempt{},
	}
	go c.run(poll)
	return c, nil
}

// topicExists asks the brokers for the topic's metadata without creating it.
func topicExists(ctx context.Context, client *kgo.Client, topic string) error {
	req := kmsg.NewPtrMetadataRequest()
	t := kmsg.NewMetadataRequestTopic()
	t.Topic = new(topic)
	req.Topics = append(req.Topics, t)
	req.AllowAutoTopicCreation = false
	resp, err := req.RequestWith(ctx, client)
	if err != nil {
		return fmt.Errorf("topic %s: %w", topic, err)
	}
	if len(resp.Topics) != 1 {
		return fmt.Errorf("topic %s: not in the brokers' metadata", topic)
	}
	if err := kerr.ErrorForCode(resp.Topics[0].ErrorCode); err != nil {
		return fmt.Errorf("topic %s: %w", topic, err)
	}
	return nil
}

// check reports whether a broker answers.
func (c *kafkaConsumer) check(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return c.client.Ping(ctx)
}

func (c *kafkaConsumer) wait() { <-c.done }

func (c *kafkaConsumer) closed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// stop lets the message in hand finish and settle, then leaves the group. At shutdown the
// context is already done, so that message fails and is fetched again by the next owner
// (TestKafkaShutdownDuringAStartLeavesTheMessageUncommitted).
func (c *kafkaConsumer) stop() {
	c.cancel()
	<-c.done
	c.client.CloseAllowingRebalance()
}

// run handles each polled batch one message at a time. After a retryable failure it skips
// the rest of that partition's batch, because retry has rewound the partition.
func (c *kafkaConsumer) run(ctx context.Context) {
	defer close(c.done)
	for {
		fetches := c.client.PollRecords(ctx, pullBatch)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			return
		}
		fetches.EachError(func(_ string, partition int32, err error) {
			c.logger.WarnContext(ctx, "kafka fetch", "partition", partition, "error", err)
		})
		retrying := map[int32]bool{}
		for it := fetches.RecordIter(); !it.Done() && ctx.Err() == nil; {
			if r := it.Next(); !retrying[r.Partition] {
				retrying[r.Partition] = !c.receive(r)
			}
		}
		c.client.AllowRebalance()
	}
}

// receive settles one message the way an HTTP sender would be answered, and reports
// whether its partition may go on to the next message. An accepted, duplicate or unmatched
// event is committed, a retryable failure is retried after a delay, and a malformed message
// is dead-lettered and committed. See deadLetterDue.
func (c *kafkaConsumer) receive(r *kgo.Record) bool {
	start := time.Now()
	ctx, span := startMessage(c.ctx, "kafka")
	defer span.End()
	logger := c.logger.With("partition", r.Partition, "offset", r.Offset)
	result, err := c.gateway.consume(ctx, logger, c.src, func() (Event, error) { return kafkaEvent(r) })
	outcome, settled := c.settle(ctx, r, result, err, logger)
	record(ctx, c.src.Namespace, c.src.Name, outcome, err, start)
	return settled
}

func (c *kafkaConsumer) settle(ctx context.Context, r *kgo.Record, result *Result, err error, logger *slog.Logger) (Outcome, bool) {
	if err == nil {
		delete(c.attempts, r.Partition)
		c.commit(ctx, r, logger)
		return result.Outcome, true
	}
	a := c.attempts[r.Partition]
	if a.offset != r.Offset {
		a = attempt{offset: r.Offset}
	}
	a.n++
	if deadLetterDue(err, a.n, c.src.Spec.Kafka.MaxDeliver, nil) {
		if c.deadLetter(ctx, r, err) == nil {
			logger.WarnContext(ctx, "message dead-lettered", "error", err, "dead_letter_topic", c.src.Spec.Kafka.DeadLetterTopic)
			c.commit(ctx, r, logger)
			return settledAs(c.src.Spec.Kafka.DeadLetterTopic), true
		}
	}
	logger.WarnContext(ctx, "event not accepted, retrying", "error", err, "attempt", a.n)
	c.attempts[r.Partition] = a
	// Rewind the partition to this message and fetch nothing from it until the delay is up.
	// Its offset stays uncommitted, so a new owner after a rebalance starts here too.
	partition := map[string][]int32{r.Topic: {r.Partition}}
	c.client.PauseFetchPartitions(partition)
	c.client.SetOffsets(map[string]map[int32]kgo.EpochOffset{r.Topic: {r.Partition: {Epoch: r.LeaderEpoch, Offset: r.Offset}}})
	time.AfterFunc(redeliveryDelay(a.n), func() { c.client.ResumeFetchPartitions(partition) })
	return OutcomeUnavailable, false
}

// commit commits the offset after r. A failed commit is only logged. A later commit covers
// r, and without one the partition's next owner fetches r again and handles it as new.
func (c *kafkaConsumer) commit(ctx context.Context, r *kgo.Record, logger *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), acceptTimeout)
	defer cancel()
	if err := c.client.CommitRecords(ctx, r); err != nil {
		logger.ErrorContext(ctx, "commit offset", "error", err)
	}
}

// deadLetter produces the message to the dead-letter topic, if there is one, with headers
// saying why and where it came from.
func (c *kafkaConsumer) deadLetter(ctx context.Context, r *kgo.Record, cause error) error {
	topic := c.src.Spec.Kafka.DeadLetterTopic
	if topic == "" {
		return nil
	}
	out := &kgo.Record{Topic: topic, Key: r.Key, Value: r.Value, Headers: append(slices.Clone(r.Headers),
		kgo.RecordHeader{Key: "kw-error", Value: []byte(cause.Error())},
		kgo.RecordHeader{Key: "kw-topic", Value: []byte(r.Topic)},
		kgo.RecordHeader{Key: "kw-partition", Value: []byte(strconv.FormatInt(int64(r.Partition), 10))},
		kgo.RecordHeader{Key: "kw-offset", Value: []byte(strconv.FormatInt(r.Offset, 10))},
	)}
	ctx, cancel := context.WithTimeout(ctx, acceptTimeout)
	defer cancel()
	if err := c.client.ProduceSync(ctx, out).FirstErr(); err != nil {
		c.logger.ErrorContext(ctx, "dead-letter produce", "topic", topic, "error", err)
		return err
	}
	return nil
}

// kafkaEvent reads a structured CloudEvent as the direct source does, and a binary-mode
// one from its ce_ headers. Any other message is {id: <topic>-<partition>-<offset>, type:
// <topic>, source: <topic>, data: <body>}, with the body parsed if it is JSON.
func kafkaEvent(r *kgo.Record) (Event, error) {
	data := messageData(r.Value)
	var ce cloudEvent
	for _, h := range r.Headers {
		v := string(h.Value)
		switch h.Key {
		case "ce_specversion":
			ce.SpecVersion = v
		case "ce_id":
			ce.ID = v
		case "ce_source":
			ce.Source = v
		case "ce_type":
			ce.Type = v
		case "ce_subject":
			ce.Subject = v
		case "ce_initiator":
			ce.Initiator = v
		}
	}
	if ce.SpecVersion != "" {
		ce.Data = data
		return ce.event()
	}
	if fields, ok := data.(map[string]any); ok && fields["specversion"] != nil {
		return parseCloudEvent(r.Value)
	}
	return Event{
		ID:     fmt.Sprintf("%s-%d-%d", r.Topic, r.Partition, r.Offset),
		Source: r.Topic,
		Type:   r.Topic,
		Data:   data,
	}, nil
}
