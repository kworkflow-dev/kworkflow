package gateway

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natstest "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/durationpb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
)

type stubConsumer struct {
	stopped bool
	// settled, when set, holds wait until it is closed.
	settled chan struct{}
}

func (s *stubConsumer) stop() { s.stopped = true }

func (s *stubConsumer) wait() {
	if s.settled != nil {
		<-s.settled
	}
}

func (s *stubConsumer) closed() bool { return false }

func (s *stubConsumer) check(context.Context) error { return nil }

// Run returns only once each consumer it stopped has settled, including one a reconcile
// pass stopped before the shutdown.
func TestRunWaitsForAConsumerStoppedEarlier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		kube := newKube(t)
		s := &Consumers{Gateway: &Gateway{Kube: kube, Logger: slog.New(slog.DiscardHandler)}, Status: kube.Status(), Namespaces: []string{ns}, Interval: time.Hour}
		c := &stubConsumer{settled: make(chan struct{})}
		s.reconcile(t.Context(), map[ctrlclient.ObjectKey]running{{Namespace: ns, Name: "gone"}: {consumer: c}})
		require.True(t, c.stopped, "the deleted source's consumer kept running")

		ctx, shutdown := context.WithCancel(t.Context())
		shutdown()
		returned := make(chan struct{})
		go func() {
			_ = s.Run(ctx)
			close(returned)
		}()
		synctest.Wait()
		select {
		case <-returned:
			t.Fatal("Run returned before the stopped consumer settled")
		default:
		}
		close(c.settled)
		<-returned
	})
}

// Without the full list of sources, a running consumer can't be told from a deleted one, so
// a failed list stops nothing. Once the list succeeds without its source, it stops.
func TestAFailedListKeepsConsumersRunning(t *testing.T) {
	listFails := true
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
			if listFails {
				return errors.New("connection refused")
			}
			return c.List(ctx, list, opts...)
		},
	}).Build()
	s := &Consumers{Gateway: &Gateway{Kube: kube, Logger: slog.New(slog.DiscardHandler)}, Status: kube.Status(), Namespaces: []string{ns}}
	c := &stubConsumer{}
	current := map[ctrlclient.ObjectKey]running{{Namespace: ns, Name: "bus"}: {consumer: c, generation: 1}}

	s.reconcile(t.Context(), current)
	require.False(t, c.stopped, "a failed list stopped a consumer")
	require.Len(t, current, 1)

	listFails = false
	s.reconcile(t.Context(), current)
	require.True(t, c.stopped, "a deleted source's consumer kept running")
	require.Empty(t, current)
}

// A source deleted and recreated between two lists has a new UID but may have the old
// generation. The old consumer, with the old URL and login, stops, and the new source starts.
func TestARecreatedSourceGetsANewConsumer(t *testing.T) {
	srv := natstest.RunServer(&server.Options{Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: t.TempDir(), NoSigs: true})
	t.Cleanup(srv.Shutdown)
	conn, err := nats.Connect(srv.ClientURL())
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	_, err = js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "EVENTS", Subjects: []string{"events.>"}})
	require.NoError(t, err)
	kube := newKube(t, &v1alpha1.EventSource{Namespace: ns, Name: "bus", UID: "new", Generation: 1, Spec: v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{
		URL: srv.ClientURL(), Stream: "EVENTS", Consumer: "kw",
	}}})
	s := &Consumers{Gateway: &Gateway{Kube: kube, Logger: slog.New(slog.DiscardHandler)}, Status: kube.Status(), Namespaces: []string{ns}}
	old := &stubConsumer{}
	current := map[ctrlclient.ObjectKey]running{{Namespace: ns, Name: "bus"}: {consumer: old, uid: "old", generation: 1}}
	t.Cleanup(func() {
		for _, c := range current {
			c.stop()
		}
	})

	s.reconcile(t.Context(), current)
	require.True(t, old.stopped, "the deleted source's consumer kept running")
	require.Len(t, current, 1)
	require.NotSame(t, old, current[ctrlclient.ObjectKey{Namespace: ns, Name: "bus"}].consumer)
	ready := readyOf(t, kube)
	require.Equal(t, metav1.ConditionTrue, ready.Status)
	require.Equal(t, "Consuming", ready.Reason)
}

// A source edited from nats to webhook needs no consumer, so its consumer stops and its
// Ready condition goes.
func TestASourceThatNeedsNoConsumerLosesReady(t *testing.T) {
	src := &v1alpha1.EventSource{Namespace: ns, Name: "bus", UID: "bus", Generation: 2, Spec: v1alpha1.EventSourceSpec{
		Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileGitHub, SecretRef: &v1alpha1.SecretRef{Name: "hook", Keys: []string{"key"}}},
	}}
	meta.SetStatusCondition(&src.Status.Conditions, metav1.Condition{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Consuming", Message: "consuming", ObservedGeneration: 1})
	kube := newKube(t, src)
	s := &Consumers{Gateway: &Gateway{Kube: kube, Logger: slog.New(slog.DiscardHandler)}, Status: kube.Status(), Namespaces: []string{ns}}
	c := &stubConsumer{}
	current := map[ctrlclient.ObjectKey]running{{Namespace: ns, Name: "bus"}: {consumer: c, uid: "bus", generation: 1}}

	s.reconcile(t.Context(), current)
	require.True(t, c.stopped, "the consumer kept running")
	require.Empty(t, current)
	var got v1alpha1.EventSource
	require.NoError(t, kube.Get(t.Context(), ctrlclient.ObjectKeyFromObject(src), &got))
	require.Nil(t, meta.FindStatusCondition(got.Status.Conditions, "Ready"))
}

// The server consumes the nats sources of the namespaces it is given and no others. Each
// source names its own durable consumer, so the stream shows which sources started.
func TestConsumersStartOnlyInTheirNamespaces(t *testing.T) {
	for _, tt := range []struct {
		name       string
		namespaces []string
		want       []string
	}{
		{"one of two", []string{ns}, []string{"kw-a"}},
		{"both", []string{ns, "team-b"}, []string{"kw-a", "kw-b"}},
		{"none", nil, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srv := natstest.RunServer(&server.Options{Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: t.TempDir(), NoSigs: true})
			t.Cleanup(srv.Shutdown)
			conn, err := nats.Connect(srv.ClientURL())
			require.NoError(t, err)
			t.Cleanup(conn.Close)
			js, err := jetstream.New(conn)
			require.NoError(t, err)
			stream, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "EVENTS", Subjects: []string{"events.>"}})
			require.NoError(t, err)
			source := func(namespace, consumer string) *v1alpha1.EventSource {
				return &v1alpha1.EventSource{Namespace: namespace, Name: "bus", Spec: v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{
					URL: srv.ClientURL(), Stream: "EVENTS", Consumer: consumer,
				}}}
			}
			kube := newKube(t, source(ns, "kw-a"), source("team-b", "kw-b"))
			s := &Consumers{Gateway: &Gateway{Kube: kube, Logger: slog.New(slog.DiscardHandler)}, Status: kube.Status(), Namespaces: tt.namespaces}
			current := map[ctrlclient.ObjectKey]running{}
			t.Cleanup(func() {
				for _, c := range current {
					c.stop()
				}
			})

			s.reconcile(t.Context(), current)
			names := stream.ConsumerNames(t.Context())
			var got []string
			for name := range names.Name() {
				got = append(got, name)
			}
			require.NoError(t, names.Err())
			slices.Sort(got)
			require.Equal(t, tt.want, got)
		})
	}
}

// The server sends a Secret's keys to no server, NATS or Kafka, for a source the Secret's
// annotation doesn't list, and the source's Ready condition says how to share it.
func TestAnUnsharedSecretIsNeverSent(t *testing.T) {
	annotations := map[string]map[string]string{
		"no annotation":     nil,
		"another source":    {v1alpha1.SharedWithAnnotation: "other"},
		"a longer name":     {v1alpha1.SharedWithAnnotation: "bus-2, other"},
		"a blank list":      {v1alpha1.SharedWithAnnotation: " "},
		"another namespace": {v1alpha1.SharedWithAnnotation: "team-b/bus"},
		"a wildcard":        {v1alpha1.SharedWithAnnotation: "*"},
		"another case":      {v1alpha1.SharedWithAnnotation: "Bus"},
		"lines of others":   {v1alpha1.SharedWithAnnotation: "other\nbus-2\n"},
	}
	specs := map[string]func(addr string) v1alpha1.EventSourceSpec{
		"nats": func(addr string) v1alpha1.EventSourceSpec {
			return v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{URL: "nats://" + addr, Stream: "EVENTS", Consumer: "kw", CredentialsRef: &v1alpha1.LocalRef{Name: "login"}}}
		},
		"kafka": func(addr string) v1alpha1.EventSourceSpec {
			return v1alpha1.EventSourceSpec{Kafka: &v1alpha1.KafkaSource{Brokers: []string{addr}, Topic: "events", Group: "kw", CredentialsRef: &v1alpha1.LocalRef{Name: "login"}}}
		},
	}
	for name, annotation := range annotations {
		for kind, spec := range specs {
			t.Run(kind+" with "+name, func(t *testing.T) {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				require.NoError(t, err)
				t.Cleanup(func() { ln.Close() })
				var dialed atomic.Bool
				go func() {
					for {
						c, err := ln.Accept()
						if err != nil {
							return
						}
						dialed.Store(true)
						c.Close()
					}
				}()
				kube := newKube(t,
					&corev1.Secret{Namespace: ns, Name: "login", Annotations: annotation, Data: map[string][]byte{"username": []byte("kw"), "password": []byte("hunter2")}},
					&v1alpha1.EventSource{Namespace: ns, Name: "bus", Generation: 1, Spec: spec(ln.Addr().String())},
				)
				s := &Consumers{Gateway: &Gateway{Kube: kube, Logger: slog.New(slog.DiscardHandler)}, Status: kube.Status(), Namespaces: []string{ns}}
				current := map[ctrlclient.ObjectKey]running{}

				s.reconcile(t.Context(), current)
				require.Empty(t, current)
				require.False(t, dialed.Load(), "the server dialed the source's server")
				require.Equal(t, metav1.Condition{
					Type: "Ready", Status: metav1.ConditionFalse, Reason: "SecretNotShared", ObservedGeneration: 1,
					Message: "secret login is not shared with this EventSource: add bus to its kworkflow.dev/event-sources annotation",
				}, readyOf(t, kube))
			})
		}
	}
}

// A source starts once its Secret lists it among others, separated by commas or lines, and
// its Ready condition follows.
func TestASourceStartsOnceItsSecretIsShared(t *testing.T) {
	srv := natstest.RunServer(&server.Options{
		Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: t.TempDir(), NoSigs: true,
		Users: []*server.User{{Username: "kw", Password: "hunter2"}},
	})
	t.Cleanup(srv.Shutdown)
	conn, err := nats.Connect(srv.ClientURL(), nats.UserInfo("kw", "hunter2"))
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	_, err = js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "EVENTS", Subjects: []string{"events.>"}})
	require.NoError(t, err)
	kube := newKube(t,
		&corev1.Secret{Namespace: ns, Name: "login", Data: map[string][]byte{"username": []byte("kw"), "password": []byte("hunter2")}},
		&v1alpha1.EventSource{Namespace: ns, Name: "bus", Generation: 1, Spec: v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{
			URL: srv.ClientURL(), Stream: "EVENTS", Consumer: "kw", CredentialsRef: &v1alpha1.LocalRef{Name: "login"},
		}}},
	)
	s := &Consumers{Gateway: &Gateway{Kube: kube, Logger: slog.New(slog.DiscardHandler)}, Status: kube.Status(), Namespaces: []string{ns}}
	current := map[ctrlclient.ObjectKey]running{}
	t.Cleanup(func() {
		for _, c := range current {
			c.stop()
		}
	})

	s.reconcile(t.Context(), current)
	require.Equal(t, "SecretNotShared", readyOf(t, kube).Reason)

	var secret corev1.Secret
	require.NoError(t, kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: ns, Name: "login"}, &secret))
	secret.Annotations = map[string]string{v1alpha1.SharedWithAnnotation: "other\nbus\n"}
	require.NoError(t, kube.Update(t.Context(), &secret))
	s.reconcile(t.Context(), current)
	require.Len(t, current, 1)
	ready := readyOf(t, kube)
	require.Equal(t, metav1.ConditionTrue, ready.Status)
	require.Equal(t, "Consuming", ready.Reason)
}

// readyOf is the Ready condition of the source bus, without its transition time.
func readyOf(t *testing.T, kube ctrlclient.Client) metav1.Condition {
	t.Helper()
	var src v1alpha1.EventSource
	require.NoError(t, kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: ns, Name: "bus"}, &src))
	ready := meta.FindStatusCondition(src.Status.Conditions, "Ready")
	require.NotNil(t, ready, "no Ready condition")
	ready.LastTransitionTime = metav1.Time{}
	return *ready
}

// An outage failure is dead-lettered once the delays between its attempts add up to an
// hour, whatever the message's timestamp. Any other failure goes after maxDeliver attempts.
func TestDeadLetterDue(t *testing.T) {
	unavailable := serviceerror.NewUnavailable("frontend down")
	for _, tc := range []struct {
		name     string
		err      error
		attempts int
		want     bool
	}{
		{"unavailable, 59 minutes of delays", unavailable, 66, false},
		{"unavailable, an hour of delays", unavailable, 67, true},
		{"wrapped deadline exceeded, 59 minutes of delays", fmt.Errorf("start: %w", serviceerror.NewDeadlineExceeded("slow")), 66, false},
		{"context deadline, 59 minutes of delays", context.DeadlineExceeded, 66, false},
		{"connection refused, 59 minutes of delays", &net.OpError{Op: "dial", Err: errors.New("connection refused")}, 66, false},
		{"canceled by a shutdown, on attempt maxDeliver", context.Canceled, 5, false},
		{"start canceled by a shutdown, on attempt maxDeliver", serviceerror.NewCanceled("context canceled"), 5, false},
		{"lane overfill on attempt maxDeliver", httpx.Error(http.StatusServiceUnavailable, "lane"), 5, true},
		{"invalid argument on attempt maxDeliver", serviceerror.NewInvalidArgument("too large"), 5, true},
		{"plain error before maxDeliver", errors.New("boom"), 4, false},
		{"panic, 59 minutes of delays", fmt.Errorf("start: %w", httpx.ErrPanic), 66, false},
		{"panic, an hour of delays", fmt.Errorf("start: %w", httpx.ErrPanic), 67, true},
		{"API server unavailable, 59 minutes of delays", apierrors.NewServiceUnavailable("etcd down"), 66, false},
		{"API server timeout, 59 minutes of delays", apierrors.NewTimeoutError("etcd timed out", 1), 66, false},
		{"API server server timeout, 59 minutes of delays", apierrors.NewServerTimeout(schema.GroupResource{Resource: "workflowtriggers"}, "list", 1), 66, false},
		{"API server throttling, 59 minutes of delays", apierrors.NewTooManyRequests("slow down", 1), 66, false},
		{"API server throttling, an hour of delays", apierrors.NewTooManyRequests("slow down", 1), 67, true},
		{"Temporal throttling, 59 minutes of delays", serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, "slow down"), 66, false},
		{"Temporal throttling, an hour of delays", serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, "slow down"), 67, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := deadLetterDue(tc.err, tc.attempts, 0, nil); got != tc.want {
				t.Errorf("deadLetterDue = %v, want %v", got, tc.want)
			}
		})
	}
}

// When the event's expressions use up their share and the accept deadline runs out, the
// event fails the same way on every delivery. So it isn't an outage, and it goes to the dead
// letters on delivery maxDeliver. A shutdown is still an outage.
func TestTheAcceptDeadlineIsNotAnOutage(t *testing.T) {
	for _, tc := range []struct {
		name     string
		source   string
		shutdown bool
		want     bool
	}{
		{"a filter runs past the deadline", "github", false, true},
		{"a correlation key runs past the deadline", "ci", false, true},
		{"shutdown after a filter used up its share", "github", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), acceptTimeout)
				defer cancel()
				expr.Overrun = func(string) { time.Sleep(acceptTimeout + time.Millisecond) }
				if tc.shutdown {
					expr.Overrun = func(string) { time.Sleep(evalTimeout + time.Second); cancel() }
				}
				t.Cleanup(func() { expr.Overrun = nil })
				filter := func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "event.type == 'pull_request'" }
				g := &Gateway{Kube: newKube(t, trigger("on-pr", "github", "review", filter), ciSource(time.Hour)), Temporal: &fakeStarter{}, Logger: slog.New(slog.DiscardHandler)}
				var src v1alpha1.EventSource
				require.NoError(t, g.Kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: ns, Name: tc.source}, &src))
				_, err := g.dispatch(ctx, &src, Event{ID: "e-1", Type: "pull_request", Data: map[string]any{}})
				require.Error(t, err)
				if got := deadLetterDue(err, 5, 0, nil); got != tc.want {
					t.Errorf("deadLetterDue(%v) on delivery maxDeliver = %v, want %v", err, got, tc.want)
				}
			})
		})
	}
}

// A Kubernetes read that hangs until the accept deadline, or answers only then, is an
// outage, even when an expression meets the ended deadline after it.
func TestASlowKubernetesReadIsAnOutage(t *testing.T) {
	filter := func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "event.type == 'pull_request'" }
	hangingList := interceptor.Funcs{List: func(ctx context.Context, _ ctrlclient.WithWatch, _ ctrlclient.ObjectList, _ ...ctrlclient.ListOption) error {
		<-ctx.Done()
		return ctx.Err()
	}}
	lateList := interceptor.Funcs{List: func(ctx context.Context, c ctrlclient.WithWatch, l ctrlclient.ObjectList, o ...ctrlclient.ListOption) error {
		<-ctx.Done()
		return c.List(context.Background(), l, o...)
	}}
	// workflowRead holds the first Workflow read until the deadline, then fails or answers.
	workflowRead := func(answer bool) interceptor.Funcs {
		var held atomic.Bool
		return interceptor.Funcs{Get: func(ctx context.Context, c ctrlclient.WithWatch, k ctrlclient.ObjectKey, o ctrlclient.Object, opts ...ctrlclient.GetOption) error {
			if _, ok := o.(*v1alpha1.Workflow); !ok || held.Swap(true) {
				return c.Get(ctx, k, o, opts...)
			}
			<-ctx.Done()
			if !answer {
				return ctx.Err()
			}
			return c.Get(context.Background(), k, o, opts...)
		}}
	}
	for _, tc := range []struct {
		name   string
		source string
		objs   []ctrlclient.Object
		f      interceptor.Funcs
	}{
		{"the Workflow read hangs", "github", []ctrlclient.Object{trigger("on-pr", "github", "review")}, workflowRead(false)},
		{"the trigger list hangs", "github", []ctrlclient.Object{trigger("on-pr", "github", "review")}, hangingList},
		{"the trigger list answers late, then a filter", "github", []ctrlclient.Object{trigger("on-pr", "github", "review", filter)}, lateList},
		{"the trigger list answers late, then no trigger", "github", nil, lateList},
		{"the trigger list answers late, then the correlation keys", "ci", []ctrlclient.Object{ciSource(time.Hour)}, lateList},
		{"the Workflow read answers late, then the next filter", "github", []ctrlclient.Object{trigger("a-first", "github", "review"), trigger("b-second", "github", "review", filter)}, workflowRead(true)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(append(baseObjects(), tc.objs...)...).WithInterceptorFuncs(tc.f).Build()
				g := &Gateway{Kube: kube, Temporal: &fakeStarter{}, Logger: slog.New(slog.DiscardHandler)}
				var src v1alpha1.EventSource
				require.NoError(t, kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: ns, Name: tc.source}, &src))
				ctx, cancel := context.WithTimeout(t.Context(), acceptTimeout)
				defer cancel()
				_, err := g.dispatch(ctx, &src, Event{ID: "e-1", Type: "pull_request", Data: map[string]any{}})
				require.Error(t, err)
				if deadLetterDue(err, 5, 0, nil) {
					t.Errorf("deadLetterDue(%v) on delivery maxDeliver = true, want false", err)
				}
			})
		})
	}
}

// throttlingFrontend is a Temporal frontend over its namespace's rate limit, with
// frontend.resourceExhaustedRetryDelayFloor set. Like the server, it puts the retry delay
// after the failure's cause.
type throttlingFrontend struct {
	workflowservice.UnimplementedWorkflowServiceServer
}

func (throttlingFrontend) GetSystemInfo(context.Context, *workflowservice.GetSystemInfoRequest) (*workflowservice.GetSystemInfoResponse, error) {
	return &workflowservice.GetSystemInfoResponse{}, nil
}

func (throttlingFrontend) StartWorkflowExecution(context.Context, *workflowservice.StartWorkflowExecutionRequest) (*workflowservice.StartWorkflowExecutionResponse, error) {
	throttled := &serviceerror.ResourceExhausted{Cause: enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, Message: "namespace rate limit exceeded"}
	st, err := throttled.Status().WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(time.Second)})
	if err != nil {
		return nil, err
	}
	return nil, st.Err()
}

// throttlingTemporal is a real Temporal client of a throttlingFrontend that takes requests
// up to maxRequest bytes.
func throttlingTemporal(t *testing.T, maxRequest int) client.Client {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(grpc.MaxRecvMsgSize(maxRequest))
	workflowservice.RegisterWorkflowServiceServer(srv, throttlingFrontend{})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	c, err := client.NewLazyClient(client.Options{HostPort: lis.Addr().String(), Namespace: "default"})
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return c
}

// A real Temporal client gives up on a throttled start once the retry delay would pass its
// deadline. The error it returns is an outage, as the API server's 429 is.
func TestTemporalThrottlingIsAnOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err := throttlingTemporal(t, 1<<20).ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "x", TaskQueue: "q"}, "wf")
	require.IsType(t, &serviceerror.ResourceExhausted{}, err)
	require.False(t, deadLetterDue(err, defaultMaxDeliver, 0, nil), "a throttled start dead-lettered on attempt maxDeliver: %v", err)
}

// A start over the frontend's message size limit fails the same way on every delivery, so it
// isn't an outage. gRPC reports it with the ResourceExhausted code too.
func TestAnOversizedStartIsNotAnOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err := throttlingTemporal(t, 1<<10).ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "x", TaskQueue: "q"}, "wf", strings.Repeat("x", 4<<10))
	require.Error(t, err)
	require.True(t, deadLetterDue(err, defaultMaxDeliver, 0, nil), "an oversized start retried past maxDeliver: %v", err)
}

// hungFrontend is a Temporal frontend that holds every start until its caller gives up.
type hungFrontend struct {
	workflowservice.UnimplementedWorkflowServiceServer
	starts atomic.Int32
}

func (*hungFrontend) GetSystemInfo(context.Context, *workflowservice.GetSystemInfoRequest) (*workflowservice.GetSystemInfoResponse, error) {
	return &workflowservice.GetSystemInfoResponse{}, nil
}

func (f *hungFrontend) StartWorkflowExecution(ctx context.Context, _ *workflowservice.StartWorkflowExecutionRequest) (*workflowservice.StartWorkflowExecutionResponse, error) {
	f.starts.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

// hungTemporal is a real Temporal client whose frontend holds every start.
func hungTemporal(t *testing.T) (client.Client, *hungFrontend) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	front := &hungFrontend{}
	srv := grpc.NewServer()
	workflowservice.RegisterWorkflowServiceServer(srv, front)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	c, err := client.NewLazyClient(client.Options{HostPort: lis.Addr().String(), Namespace: "default"})
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return c, front
}

// startingFrontend is a Temporal frontend that takes every start.
type startingFrontend struct {
	workflowservice.UnimplementedWorkflowServiceServer
}

func (startingFrontend) GetSystemInfo(context.Context, *workflowservice.GetSystemInfoRequest) (*workflowservice.GetSystemInfoResponse, error) {
	return &workflowservice.GetSystemInfoResponse{}, nil
}

func (startingFrontend) StartWorkflowExecution(context.Context, *workflowservice.StartWorkflowExecutionRequest) (*workflowservice.StartWorkflowExecutionResponse, error) {
	return &workflowservice.StartWorkflowExecutionResponse{RunId: "r"}, nil
}

// refusals is TLS that notes when the side it runs on refuses the other's certificate.
type refusals struct {
	credentials.TransportCredentials
	refused *atomic.Bool
}

func (r refusals) note(err error) {
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		r.refused.Store(true)
	}
}

func (r refusals) ClientHandshake(ctx context.Context, authority string, raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, info, err := r.TransportCredentials.ClientHandshake(ctx, authority, raw)
	r.note(err)
	return conn, info, err
}

func (r refusals) ServerHandshake(raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, info, err := r.TransportCredentials.ServerHandshake(raw)
	r.note(err)
	return conn, info, err
}

// A certificate that Temporal or its client refuses is an outage, because it can be renewed or
// put right within the hour, and then the same client starts the run.
func TestARefusedCertificateIsAnOutage(t *testing.T) {
	newCA := func() (*x509.Certificate, *ecdsa.PrivateKey) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		ca := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
		der, err := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
		require.NoError(t, err)
		ca, err = x509.ParseCertificate(der)
		require.NoError(t, err)
		return ca, key
	}
	ca, caKey := newCA()
	otherCA, otherKey := newCA()
	trusted := x509.NewCertPool()
	trusted.AddCert(ca)
	issue := func(name string, valid time.Duration, by *x509.Certificate, byKey *ecdsa.PrivateKey) *tls.Certificate {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{SerialNumber: big.NewInt(2), DNSNames: []string{name}, NotAfter: time.Now().Add(valid)}, by, &key.PublicKey, byKey)
		require.NoError(t, err)
		return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	}
	good := issue("temporal", time.Hour, ca, caKey)
	expired := issue("temporal", -time.Hour, ca, caKey)
	untrusted := issue("temporal", time.Hour, otherCA, otherKey)
	for _, tc := range []struct {
		name           string
		server, client *tls.Certificate
	}{
		{"expired server", expired, good},
		{"server for another name", issue("other", time.Hour, ca, caKey), good},
		{"untrusted server", untrusted, good},
		{"expired client", good, expired},
		{"untrusted client", good, untrusted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var serverCert, clientCert atomic.Pointer[tls.Certificate]
			serverCert.Store(tc.server)
			clientCert.Store(tc.client)
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			var refused atomic.Bool
			srv := grpc.NewServer(grpc.Creds(refusals{credentials.NewTLS(&tls.Config{
				GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return serverCert.Load(), nil },
				ClientCAs:      trusted, ClientAuth: tls.RequireAndVerifyClientCert,
			}), &refused}))
			workflowservice.RegisterWorkflowServiceServer(srv, startingFrontend{})
			go func() { _ = srv.Serve(lis) }()
			t.Cleanup(srv.Stop)
			c, err := client.NewLazyClient(client.Options{HostPort: lis.Addr().String(), Namespace: "default", ConnectionOptions: client.ConnectionOptions{DialOptions: []grpc.DialOption{
				grpc.WithTransportCredentials(refusals{credentials.NewTLS(&tls.Config{
					RootCAs: trusted, ServerName: "temporal",
					GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return clientCert.Load(), nil },
				}), &refused}),
			}}})
			require.NoError(t, err)
			t.Cleanup(c.Close)
			start := func() error {
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
				defer cancel()
				_, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "x", TaskQueue: "q"}, "wf")
				return err
			}
			err = start()
			require.Error(t, err)
			// The error can't prove it. When Temporal refuses the client, the connection can break
			// before the client reads why, and the error says only "broken pipe".
			require.Eventually(t, refused.Load, wait, tick, "one side to refuse the certificate")
			require.False(t, deadLetterDue(err, defaultMaxDeliver, 0, nil), "dead-lettered on delivery maxDeliver: %v", err)
			serverCert.Store(good)
			clientCert.Store(good)
			require.Eventually(t, func() bool { return start() == nil }, wait, tick, "a start with the renewed certificate")
		})
	}
}
