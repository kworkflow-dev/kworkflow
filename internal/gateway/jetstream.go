package gateway

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
)

// A message can take a dispatch and a dead-letter publish of acceptTimeout each, and a
// reconnect while it is in hand can pull one more to wait behind it. The ack deadline
// leaves room beyond those two for the ack to wait out a reconnect.
const ackWait = 9 * acceptTimeout

// Consume reports a stalled connection once it misses two heartbeats.
const pullHeartbeat = 2 * time.Second

type natsConsumer struct {
	ctx         context.Context
	gateway     *Gateway
	logger      *slog.Logger
	src         *v1alpha1.EventSource
	conn        *nats.Conn
	js          jetstream.JetStream
	reconnected chan struct{}
	cancel      context.CancelFunc
	done        chan struct{}
}

func (g *Gateway) newNATSConsumer(ctx context.Context, src *v1alpha1.EventSource) (_ *natsConsumer, err error) {
	spec := src.Spec.NATS
	logger := g.Logger.With("namespace", src.Namespace, "source", src.Name)
	opts := []nats.Option{
		nats.Name("kworkflow " + src.Namespace + "/" + src.Name),
		nats.MaxReconnects(-1),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			logger.ErrorContext(ctx, "nats connection", "error", err)
		}),
	}
	if ref := spec.CredentialsRef; ref != nil {
		read := func(timeout time.Duration) (natsLogin, error) {
			ctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			data, err := g.credentials(ctx, src, ref.Name)
			if err != nil {
				return natsLogin{}, err
			}
			login, err := parseNATSLogin(data)
			if err != nil {
				return natsLogin{}, fmt.Errorf("secret %s: %w", ref.Name, err)
			}
			return login, nil
		}
		last, err := read(acceptTimeout)
		if err != nil {
			return nil, err
		}
		// The Secret is read again for each login, and a failed login is retried instead of
		// closing the connection. A changed password takes effect on the next try, and the
		// ack of the message in hand goes out on this connection once it does. nats.go logs
		// in while it holds the connection's lock, and NATS allows a login 2s, so a read that
		// fails or takes over 1s logs in with the credentials last read. nats.go calls these
		// callbacks one at a time, so they share last without a lock.
		login := func() natsLogin {
			fresh, err := read(time.Second)
			if err == nil && (fresh.key == nil) != (last.key == nil) {
				err = fmt.Errorf("secret %s switched between a creds key and a username", ref.Name)
			}
			if err != nil {
				logger.WarnContext(ctx, "nats login with the credentials last read", "error", err)
				return last
			}
			last = fresh
			return last
		}
		if last.key != nil {
			var current natsLogin
			opts = append(opts, nats.UserJWT(func() (string, error) {
				current = login()
				return current.jwt, nil
			}, func(nonce []byte) ([]byte, error) {
				return current.key.Sign(nonce)
			}))
		} else {
			opts = append(opts, nats.UserInfoHandler(func() (string, string) {
				current := login()
				return current.user, current.password
			}))
		}
		opts = append(opts, nats.IgnoreAuthErrorAbort())
	}
	conn, err := nats.Connect(spec.URL, opts...)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			conn.Close()
		}
	}()
	js, err := jetstream.New(conn)
	if err != nil {
		return nil, err
	}
	// Fails without JetStream or without the stream; there is no fallback to core NATS.
	cons, err := js.CreateOrUpdateConsumer(ctx, spec.Stream, jetstream.ConsumerConfig{
		Durable:       spec.Consumer,
		FilterSubject: spec.FilterSubject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       ackWait,
	})
	if err != nil {
		return nil, fmt.Errorf("consumer %s on stream %s: %w", spec.Consumer, spec.Stream, err)
	}
	// stop ends consuming. The server's shutdown does not, so a consumer it stops is not
	// mistaken for a failed one and restarted.
	run, stop := context.WithCancel(context.WithoutCancel(ctx))
	c := &natsConsumer{
		ctx:         ctx,
		gateway:     g,
		logger:      logger,
		src:         src,
		conn:        conn,
		js:          js,
		reconnected: make(chan struct{}, 1),
		cancel:      stop,
		done:        make(chan struct{}),
	}
	conn.SetReconnectHandler(func(*nats.Conn) {
		select {
		case c.reconnected <- struct{}{}:
		default:
		}
	})
	go c.run(run, cons)
	return c, nil
}

var errNoMetadata = httpx.Error(http.StatusBadRequest, "no JetStream metadata")

// natsLogin is what one login to NATS sends: the JWT and key of a creds file, or a username
// and password.
type natsLogin struct {
	jwt            string
	key            nkeys.KeyPair
	user, password string
}

// parseNATSLogin reads the creds file in a Secret's data, or its username and password when
// it has no creds key. A creds file must hold a user's JWT and the seed of that user. Given
// a seed alone, nkeys returns the seed as the JWT, which would send it to NATS.
func parseNATSLogin(data map[string][]byte) (natsLogin, error) {
	if creds := data["creds"]; len(creds) > 0 {
		key, err := nkeys.ParseDecoratedUserNKey(creds)
		if err != nil {
			return natsLogin{}, fmt.Errorf("creds: %w", err)
		}
		token, _ := nkeys.ParseDecoratedJWT(creds)
		claims, err := jwt.DecodeUserClaims(token)
		if err != nil {
			return natsLogin{}, errors.New("creds: no user JWT")
		}
		if public, _ := key.PublicKey(); claims.Subject != public {
			return natsLogin{}, errors.New("creds: the JWT is for another user than the seed")
		}
		return natsLogin{jwt: token, key: key}, nil
	}
	if len(data["username"]) == 0 {
		return natsLogin{}, errors.New("no creds or username key")
	}
	return natsLogin{user: string(data["username"]), password: string(data["password"])}, nil
}

// run pulls one message at a time, because the handler is serial and a message pulled
// ahead would wait with its ack deadline running. After a reconnect, nats.go Consume pulls
// again without counting the pull still waiting, so it would hold one more message each
// time. run starts a new Consume instead. Draining the old one ends its pulls with its
// inbox, lets the message in hand settle, and handles any message the server sent before it
// saw the inbox go. A reconnect during the drain doesn't subscribe the inbox again, so the
// server is left nothing to deliver to.
//
// Consume also pulls again on the same inbox when it misses heartbeats, as in a stall with
// no disconnect, and each pull that expired during the stall starts another.
// run starts a new Consume then too, but only once a round trip shows the stall is over.
// A drain during the stall would give up on its 10s flush and drop a message the server
// sent into the stall.
func (c *natsConsumer) run(ctx context.Context, cons jetstream.Consumer) {
	defer close(c.done)
	defer c.closeConn()
	for ctx.Err() == nil && !c.conn.IsClosed() {
		stalled := make(chan struct{}, 1)
		consume, err := cons.Consume(c.receive, jetstream.PullMaxMessages(1), jetstream.PullHeartbeat(pullHeartbeat),
			jetstream.ConsumeErrHandler(func(cc jetstream.ConsumeContext, err error) {
				c.logger.WarnContext(ctx, "jetstream consume", "error", err)
				switch {
				case errors.Is(err, nats.ErrNoResponders):
					// The consumer was deleted while no pull was waiting, as with a message in
					// hand, so only the next pull finds out.
					cc.Stop()
				case errors.Is(err, jetstream.ErrNoHeartbeat):
					select {
					case stalled <- struct{}{}:
					default:
					}
				}
			}))
		if err != nil {
			c.logger.ErrorContext(ctx, "jetstream consume", "error", err)
			return
		}
		// Closed fires once the message in hand settles. Asked again after the connection
		// closes, it would fire at once.
		closed := consume.Closed()
		select {
		case <-closed:
			// The consumer was deleted. Reconcile creates it again.
			return
		case <-ctx.Done():
		case <-c.reconnected:
		case <-stalled:
			// A PONG comes after everything the server sent before it, so once one arrives
			// the drain has whatever the stall held.
			for ctx.Err() == nil && !c.conn.IsClosed() && c.conn.FlushTimeout(time.Second) != nil {
			}
		}
		consume.Drain()
		<-closed
		c.awaitConnected(ctx)
	}
}

// awaitConnected waits out a reconnect. A Consume started during one never sees the
// connection reconnecting, so it would queue a pull for each missed heartbeat and send them
// all once the connection is back. nats.go reports CONNECTED before it resends what it
// holds, and a failed resend goes back to reconnecting, so the state is checked again.
func (c *natsConsumer) awaitConnected(ctx context.Context) {
	status := c.conn.StatusChanged(nats.CONNECTED, nats.CLOSED)
	defer c.conn.RemoveStatusListener(status)
	for !c.conn.IsConnected() && !c.conn.IsClosed() {
		select {
		case <-status:
		case <-ctx.Done():
			return
		}
	}
}

// closeConn closes the connection once it has sent what it holds, such as an ack published
// while it reconnects. Drain on a reconnecting connection would close it at once and drop
// that. Past ackWait the server has given up on those acks anyway.
func (c *natsConsumer) closeConn() {
	deadline := time.Now().Add(ackWait)
	for c.conn.FlushTimeout(time.Until(deadline)) != nil && !c.conn.IsClosed() && time.Now().Before(deadline) {
	}
	_ = c.conn.Drain()
}

// check reports whether the connection is up. nats.go keeps trying to bring one back.
func (c *natsConsumer) check(context.Context) error {
	if c.conn.IsConnected() {
		return nil
	}
	return fmt.Errorf("nats is %s: %w", c.conn.Status(), cmp.Or(c.conn.LastError(), nats.ErrDisconnected))
}

func (c *natsConsumer) wait() { <-c.done }

func (c *natsConsumer) closed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// stop lets the message in hand finish and settle, then closes the connection. It
// returns at once, so stopping one source doesn't hold up the others.
func (c *natsConsumer) stop() {
	c.cancel()
}

// receive settles one delivery the way an HTTP sender would be answered: an accepted,
// duplicate or unmatched event is acked, a retryable failure is redelivered after a
// delay, and a malformed message is dead-lettered. See deadLetterDue.
func (c *natsConsumer) receive(msg jetstream.Msg) {
	start := time.Now()
	ctx, span := startMessage(c.ctx, "nats")
	defer span.End()
	meta, err := msg.Metadata()
	if err != nil {
		c.logger.ErrorContext(ctx, "message without JetStream metadata", "subject", msg.Subject(), "error", err)
		_ = msg.Term()
		record(ctx, c.src.Namespace, c.src.Name, OutcomeDropped, errNoMetadata, start)
		return
	}
	logger := c.logger.With("stream", meta.Stream, "sequence", meta.Sequence.Stream, "delivery", meta.NumDelivered)
	result, err := c.gateway.consume(ctx, logger, c.src, func() (Event, error) { return natsEvent(meta, msg.Subject(), msg.Data()) })
	outcome, settleErr := c.settle(ctx, msg, meta, result, err, logger)
	if settleErr != nil {
		logger.ErrorContext(ctx, "settle message", "error", settleErr)
	}
	record(ctx, c.src.Namespace, c.src.Name, outcome, err, start)
}

func (c *natsConsumer) settle(ctx context.Context, msg jetstream.Msg, meta *jetstream.MsgMetadata, result *Result, err error, logger *slog.Logger) (Outcome, error) {
	if err == nil {
		return result.Outcome, msg.Ack()
	}
	if deadLetterDue(err, int(meta.NumDelivered), c.src.Spec.NATS.MaxDeliver, func() bool { return c.expiring(ctx, meta) }) {
		if c.deadLetter(ctx, msg, meta, err) == nil {
			logger.WarnContext(ctx, "message terminated", "error", err, "dead_letter_subject", c.src.Spec.NATS.DeadLetterSubject)
			return settledAs(c.src.Spec.NATS.DeadLetterSubject), msg.Term()
		}
	}
	logger.WarnContext(ctx, "event not accepted, redelivering", "error", err)
	return OutcomeUnavailable, msg.NakWithDelay(redeliveryDelay(int(meta.NumDelivered)))
}

// expiring reports whether the message's next delivery would come after half the stream's
// MaxAge, even on the first one (TestJetStreamDeadLettersAnOldMessageOnItsFirstOutageFailure).
// Retries of an old message take time from the messages that wait with it, and the stream
// deletes those at their MaxAge too. Without a dead-letter subject it reports false. When the
// stream's info can't be read, it reports whether the message has had maxDeliver deliveries
// (TestJetStreamDeadLettersAnOutageInTime, TestJetStreamRedeliversAnOutageWhenStreamInfoFails,
// TestJetStreamDeadLettersAnOutageAtMaxDeliverWithoutStreamInfo).
func (c *natsConsumer) expiring(ctx context.Context, meta *jetstream.MsgMetadata) bool {
	if c.src.Spec.NATS.DeadLetterSubject == "" {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	stream, err := c.js.Stream(ctx, meta.Stream)
	if err != nil {
		c.logger.WarnContext(ctx, "read stream for its max age", "stream", meta.Stream, "error", err)
		return int(meta.NumDelivered) >= cmp.Or(c.src.Spec.NATS.MaxDeliver, defaultMaxDeliver)
	}
	maxAge := stream.CachedInfo().Config.MaxAge
	return maxAge > 0 && time.Since(meta.Timestamp)+redeliveryDelay(int(meta.NumDelivered)) > maxAge/2
}

// deadLetter publishes the message to the dead-letter subject, if there is one, with
// headers saying why and where it came from.
func (c *natsConsumer) deadLetter(ctx context.Context, msg jetstream.Msg, meta *jetstream.MsgMetadata, cause error) error {
	subject := c.src.Spec.NATS.DeadLetterSubject
	if subject == "" {
		return nil
	}
	out := nats.NewMsg(subject)
	out.Data = msg.Data()
	for k, v := range msg.Headers() {
		// Nats- headers steer a publish, such as an expected last sequence, and would make
		// this one fail.
		if !strings.HasPrefix(k, "Nats-") {
			out.Header[k] = v
		}
	}
	out.Header.Set("Kw-Error", cause.Error())
	out.Header.Set("Kw-Stream", meta.Stream)
	out.Header.Set("Kw-Sequence", strconv.FormatUint(meta.Sequence.Stream, 10))
	out.Header.Set("Kw-Subject", msg.Subject())
	ctx, cancel := context.WithTimeout(ctx, acceptTimeout)
	defer cancel()
	if _, err := c.js.PublishMsg(ctx, out); err != nil {
		c.logger.ErrorContext(ctx, "dead-letter publish", "subject", subject, "error", err)
		return err
	}
	return nil
}

// natsEvent reads a structured CloudEvent as the direct source does. Any other message is
// {id: <stream>-<sequence>, type: <subject>, source: <stream>, data: <body>}, with the
// body parsed if it is JSON.
func natsEvent(meta *jetstream.MsgMetadata, subject string, body []byte) (Event, error) {
	data := messageData(body)
	if fields, ok := data.(map[string]any); ok && fields["specversion"] != nil {
		return parseCloudEvent(body)
	}
	return Event{
		ID:     fmt.Sprintf("%s-%d", meta.Stream, meta.Sequence.Stream),
		Source: meta.Stream,
		Type:   subject,
		Data:   data,
	}, nil
}
