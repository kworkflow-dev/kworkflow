package gateway

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/prometheus/client_golang/prometheus"
	"go.temporal.io/api/serviceerror"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

const defaultMaxDeliver = 5

// outageRetry is how long the server retries an event that fails in an outage before it
// dead-letters it. It is a var so that tests can shorten it.
var outageRetry = time.Hour

// Consumers runs one consumer for each nats or kafka EventSource in Namespaces. It lists
// them every Interval, because the server's Kubernetes client has no cache to watch.
type Consumers struct {
	Gateway *Gateway
	// Status writes each source's Ready condition.
	Status     ctrlclient.SubResourceWriter
	Namespaces []string
	Interval   time.Duration
	stopped    sync.WaitGroup
	// up holds the sources that have a kw_consumer_up series.
	up map[ctrlclient.ObjectKey]*v1alpha1.EventSource
}

var consumerUp = func() *prometheus.GaugeVec {
	g := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "kw_consumer_up", Help: "Whether this server consumes a nats or kafka source, 1 or 0."}, []string{"namespace", "source"})
	metrics.Registry.MustRegister(g)
	return g
}()

// consumer is a running nats or kafka source.
type consumer interface {
	// stop lets the message in hand finish and settle, then disconnects.
	stop()
	// wait returns once a stopped consumer has settled its message.
	wait()
	// closed reports that the consumer ended by itself.
	closed() bool
	// check returns why the consumer can't reach its broker now, or nil.
	check(ctx context.Context) error
}

type running struct {
	consumer
	uid        types.UID
	generation int64
}

// Run consumes until ctx is done. It returns once every consumer it stopped has settled its
// message, so the process doesn't exit before the settle reaches the broker
// (TestJetStreamAckAfterAShutdownDuringAnOutageLands). Once it has stopped the consumers, it
// waits at most acceptTimeout for a JetStream settle. A broker that can't take the settle by
// then won't take it before the pod's termination grace period ends, and the process still
// has to flush its traces (TestJetStreamShutdownDoesNotWaitOutAnUnreachableServer).
func (s *Consumers) Run(ctx context.Context) error {
	current := map[ctrlclient.ObjectKey]running{}
	defer func() {
		for _, c := range current {
			s.stop(c)
		}
		settled := make(chan struct{})
		go func() {
			s.stopped.Wait()
			close(settled)
		}()
		select {
		case <-settled:
		case <-time.After(acceptTimeout):
		}
	}()
	tick := time.NewTicker(s.Interval)
	defer tick.Stop()
	for {
		s.reconcile(ctx, current)
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

// reconcile stops the consumers whose source is gone, changed or closed, and starts one for
// every source without one. A source that fails to start is retried on the next tick. A
// source that needs no consumer loses its Ready condition. A running consumer's connection is
// checked each time, for kw_consumer_up alone (TestAConsumerReportsALostBroker). Ready is one per
// source, and servers that disagree about the broker would each keep changing it.
func (s *Consumers) reconcile(ctx context.Context, current map[ctrlclient.ObjectKey]running) {
	want := map[ctrlclient.ObjectKey]*v1alpha1.EventSource{}
	for _, ns := range s.Namespaces {
		var list v1alpha1.EventSourceList
		if err := s.Gateway.Kube.List(ctx, &list, ctrlclient.InNamespace(ns)); err != nil {
			// Without the full list, a running consumer can't be told from a deleted one.
			s.Gateway.Logger.ErrorContext(ctx, "list event sources", "namespace", ns, "error", err)
			return
		}
		for i := range list.Items {
			src := &list.Items[i]
			startCounts(ctx, src)
			if src.Spec.NATS != nil || src.Spec.Kafka != nil {
				want[ctrlclient.ObjectKeyFromObject(src)] = src
			} else if after := src.DeepCopy(); meta.RemoveStatusCondition(&after.Status.Conditions, "Ready") {
				s.patchStatus(ctx, src, after)
			}
		}
	}
	for key, c := range current {
		if src, ok := want[key]; ok && src.UID == c.uid && src.Generation == c.generation && !c.closed() {
			continue
		}
		s.stop(c)
		delete(current, key)
	}
	for key := range s.up {
		if want[key] == nil {
			consumerUp.DeleteLabelValues(key.Namespace, key.Name)
		}
	}
	s.up = want
	// Checked together, because an unreachable broker answers none of them until its timeout.
	var checks sync.WaitGroup
	defer checks.Wait()
	for key, src := range want {
		if c, ok := current[key]; ok {
			checks.Go(func() { s.consuming(ctx, src, "BrokerUnreachable", c.check(ctx)) })
			continue
		}
		var c consumer
		var err error
		if src.Spec.Kafka != nil {
			c, err = s.Gateway.newKafkaConsumer(ctx, src)
		} else {
			c, err = s.Gateway.newNATSConsumer(ctx, src)
		}
		s.report(ctx, src, err)
		if err != nil {
			continue
		}
		current[key] = running{c, src.UID, src.Generation}
	}
}

func (s *Consumers) stop(c consumer) {
	c.stop()
	s.stopped.Go(c.wait)
}

// startCounts starts the counters of src's lost and delayed events at 0, so that increase() sees the
// first one.
func startCounts(ctx context.Context, src *v1alpha1.EventSource) {
	reasons := map[Outcome][]string{OutcomeUnavailable: {"outage", "error"}}
	if src.Spec.NATS != nil || src.Spec.Kafka != nil {
		reasons[OutcomeDeadLettered] = []string{"invalid", "outage", "error"}
		reasons[OutcomeDropped] = reasons[OutcomeDeadLettered]
	}
	for outcome, reasons := range reasons {
		for _, reason := range reasons {
			count(ctx, 0, src.Namespace, src.Name, outcome, reason)
		}
	}
}

// settledAs is the outcome of a message that isn't delivered again. deadLetters is where the source
// sends those, if anywhere.
func settledAs(deadLetters string) Outcome {
	if deadLetters == "" {
		return OutcomeDropped
	}
	return OutcomeDeadLettered
}

// consuming sets kw_consumer_up for src. An err is why the server doesn't consume it, and it is
// logged with reason.
func (s *Consumers) consuming(ctx context.Context, src *v1alpha1.EventSource, reason string, err error) {
	if ctx.Err() != nil {
		return // the server is stopping, which fails every check
	}
	up := 1.0
	if err != nil {
		up = 0
		s.Gateway.Logger.ErrorContext(ctx, "source not consumed", "namespace", src.Namespace, "source", src.Name, "reason", reason, "error", err)
	}
	consumerUp.WithLabelValues(src.Namespace, src.Name).Set(up)
}

// report sets kw_consumer_up and src's Ready condition from the outcome of starting it, when that
// changed it.
func (s *Consumers) report(ctx context.Context, src *v1alpha1.EventSource, err error) {
	ready := metav1.Condition{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Consuming", Message: "consuming", ObservedGeneration: src.Generation}
	if err != nil {
		ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, "StartFailed", err.Error()
		if errors.Is(err, errNotShared) {
			ready.Reason = "SecretNotShared"
		}
	}
	s.consuming(ctx, src, ready.Reason, err)
	// The started consumer reads src, and Patch writes the response into what it patches.
	after := src.DeepCopy()
	if meta.SetStatusCondition(&after.Status.Conditions, ready) {
		s.patchStatus(ctx, src, after)
	}
}

func (s *Consumers) patchStatus(ctx context.Context, src, after *v1alpha1.EventSource) {
	if err := s.Status.Patch(ctx, after, ctrlclient.MergeFrom(src)); err != nil {
		s.Gateway.Logger.ErrorContext(ctx, "report source status", "namespace", src.Namespace, "source", src.Name, "error", err)
	}
}

var errNotShared = errors.New("not shared with this EventSource")

// credentials reads a Secret that src uses: the one a nats or kafka source logs in with, or
// the keys a webhook or direct source checks senders against. The server can read Secrets
// the source's writer can't, so it refuses a Secret whose annotation doesn't list the source
// (TestAnUnsharedSecretIsNeverSent, TestAnUnsharedSecretRefAnswersEveryTokenAlike).
func (g *Gateway) credentials(ctx context.Context, src *v1alpha1.EventSource, name string) (map[string][]byte, error) {
	var secret corev1.Secret
	if err := g.Kube.Get(ctx, ctrlclient.ObjectKey{Namespace: src.Namespace, Name: name}, &secret); err != nil {
		return nil, fmt.Errorf("read secret %s: %w", name, err)
	}
	shared := strings.FieldsFunc(secret.Annotations[v1alpha1.SharedWithAnnotation], func(r rune) bool { return r == ',' || unicode.IsSpace(r) })
	if !slices.Contains(shared, src.Name) {
		return nil, fmt.Errorf("secret %s is %w: add %s to its %s annotation", name, errNotShared, src.Name, v1alpha1.SharedWithAnnotation)
	}
	return secret.Data, nil
}

// deadLetterDue reports whether a failed message goes to the dead letters. A rejected event
// goes at once, and any other failure after maxDeliver attempts. An outage failure goes
// as soon as expiring reports true, and otherwise waits until the delays between its
// attempts add up to outageRetry (TestDeadLetterDue, TestJetStreamDeadLettersAnOutageInTime). A
// panic waits as an outage does, because it is a bug here that an upgrade can fix.
func deadLetterDue(err error, attempts, maxDeliver int, expiring func() bool) bool {
	outage := outage(err) || errors.Is(err, httpx.ErrPanic)
	switch {
	case outcomeLabel(nil, err) == OutcomeRejected:
		return true
	case outage && expiring != nil && expiring():
		return true
	case attempts < cmp.Or(maxDeliver, defaultMaxDeliver):
		return false
	case !outage:
		return true
	}
	var waited time.Duration
	for n := 1; n < attempts && waited < outageRetry; n++ {
		waited += redeliveryDelay(n)
	}
	return waited >= outageRetry
}

// outage reports whether err is what Temporal or Kubernetes being down produces: a
// connection that fails or times out, or a server that is overloaded. A shutdown, as
// in a node drain, counts too. The Temporal client reports one as *serviceerror.Canceled
// (TestKafkaShutdownDuringAStartLeavesTheMessageUncommitted, TestJetStreamShutdownDuringAStartRedeliversTheMessage).
// A certificate that Temporal or the client refuses counts too. The client reports it as
// Unavailable, as it does a refused connection, and the text doesn't always name the certificate
// (TestARefusedCertificateIsAnOutage).
// A start over gRPC's message size limit isn't an outage, and the Temporal client reports
// it as a GrpcMessageTooLargeError, not a ResourceExhausted (TestTemporalThrottlingIsAnOutage,
// TestAnOversizedStartIsNotAnOutage).
func outage(err error) bool {
	_, unavailable := errors.AsType[*serviceerror.Unavailable](err)
	_, deadline := errors.AsType[*serviceerror.DeadlineExceeded](err)
	_, canceled := errors.AsType[*serviceerror.Canceled](err)
	_, throttled := errors.AsType[*serviceerror.ResourceExhausted](err)
	_, network := errors.AsType[net.Error](err)
	return unavailable || deadline || canceled || throttled || network || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		apierrors.IsServerTimeout(err) || apierrors.IsTimeout(err) || apierrors.IsServiceUnavailable(err) || apierrors.IsTooManyRequests(err)
}

// redeliveryDelay is the wait before a failed message's next attempt: 5 seconds for each
// attempt so far, at most one minute.
func redeliveryDelay(attempts int) time.Duration {
	return min(time.Duration(attempts)*5*time.Second, time.Minute)
}

// messageData is a message body as event data: parsed if it is JSON, a string otherwise.
func messageData(body []byte) any {
	var data any
	if json.Unmarshal(body, &data) != nil {
		data = string(body)
	}
	return data
}
