package slackbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	temporalinterceptor "go.temporal.io/sdk/interceptor"
	sdklog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/intake"
	chatthread "github.com/kworkflow-dev/kworkflow/internal/chat/thread"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/people"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/internal/tracing"
	"github.com/kworkflow-dev/kworkflow/internal/wiring"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// wholePath is a fake Slack, a bridge, the server and a worker as the binary wires them, and Temporal's dev
// server. Each can stop and start again.
type wholePath struct {
	t      *testing.T
	fs     *fakeSlack
	client client.Client
	queue  string
	kube   ctrlclient.Client
	// workflow is the name of the Workflow whose runs people ask for with "ship <issue>".
	workflow string
	// working is the Workflow whose agent works before somebody ships, and agent the agent of both the
	// Workflow and the channel CTALK. It ends its work once ready says so.
	working ir.Definition
	agent   *fakea2a.Server
	ready   atomic.Bool
	server  http.Handler
	inbox   *inbox.Inbox
	address string
	token   string
	// noTemporal has Temporal answer nobody.
	noTemporal atomic.Bool
	spans      *tracetest.SpanRecorder
	logs       lockedBuffer
	mu         sync.Mutex
	// asked are the paths that the server was asked for.
	asked []string
	// broken, when set, answers a request in the server's place, unless it returns false.
	broken atomic.Pointer[func(http.ResponseWriter, *http.Request) bool]
	// slow has the inbox take a click at once, and say so when slow is false again. clicks counts those that it has.
	slow   atomic.Bool
	clicks atomic.Int32
	// issue makes each ask one for its own run.
	issue int
	// secretFile, when set, has the bridges take Slack's requests in webhook mode, signed with webhookSecret.
	secretFile string
	// connectByEmail is Connect of the bridges that connect starts.
	connectByEmail bool
	// lookEvery is lookEvery of the bridges that connect starts, and bridge is the last of them.
	lookEvery time.Duration
	bridge    *Bridge
	// people is the answer about alice's name, which refuses nobody until a test stores one.
	people atomic.Pointer[people.Answer]
	// accounts are what the records say of each account, beside alice's record. A test can store another
	// answer for her account.
	accounts atomic.Pointer[map[v1alpha1.Account]people.Answer]
	// talksInReview has an agent answer in CREVIEW too, where people ask for runs.
	talksInReview bool
	// readerWrote says that the bridge sent something else than a GET in a reader's name.
	readerWrote atomic.Bool
}

const webhookSecret = "hunter2-signing-secret"

// onBothTransports runs test once over Socket Mode and once in webhook mode.
func onBothTransports(t *testing.T, test func(t *testing.T, p *wholePath)) {
	t.Run("socket", func(t *testing.T) { test(t, newWholePath(t)) })
	t.Run("webhook", func(t *testing.T) { test(t, newWebhookPath(t)) })
}

func newWebhookPath(t *testing.T) *wholePath {
	p := newWholePath(t)
	p.secretFile = filepath.Join(t.TempDir(), "signing-secret")
	require.NoError(t, os.WriteFile(p.secretFile, []byte(webhookSecret+"\n"), 0o600))
	return p
}

// reach is how the fake Slack reaches one bridge: its Socket Mode connection, or its URL in webhook mode.
type reach struct {
	conn *websocket.Conn
	url  string
}

func (p *wholePath) reach() reach {
	p.fs.Mu.Lock()
	defer p.fs.Mu.Unlock()
	return reach{p.fs.Conn, p.fs.RequestURL}
}

// pushTo sends m to the bridge at r alone, in an envelope with id.
func (p *wholePath) pushTo(r reach, id string, m humanSaid) {
	if r.url != "" {
		go p.fs.Post(r.url, webhookSecret, id, "events_api", m.payload, 0)
		return
	}
	p.fs.Mu.Lock()
	defer p.fs.Mu.Unlock()
	p.fs.Push(r.conn, id, "events_api", m.payload, 0)
}

type lockedBuffer struct {
	mu sync.Mutex
	bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.Buffer.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.Buffer.String()
}

type onlyTheWorker struct{}

func (onlyTheWorker) Review(_ context.Context, token string) (authenticationv1.UserInfo, error) {
	return authenticationv1.UserInfo{Username: token}, nil
}

// wholePaths keeps apart the threads of tests that begin in the same second.
var wholePaths atomic.Int64

func newWholePath(t *testing.T) *wholePath {
	p := &wholePath{t: t, queue: testutil.Queue(t), spans: tracetest.NewSpanRecorder()}
	tp, prop := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(p.spans)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTracerProvider(tp); otel.SetTextMapPropagator(prop) })
	tracer, err := engine.NewTracingInterceptor(nil)
	require.NoError(t, err)
	p.client = testutil.Temporal(t, client.Options{Namespace: testNamespace, Logger: sdklog.NewStructuredLogger(p.logger()), DataConverter: engine.DataConverter(), Interceptors: []temporalinterceptor.ClientInterceptor{tracer},
		ConnectionOptions: client.ConnectionOptions{DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(
			func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				if p.noTemporal.Load() {
					return status.Error(codes.Unavailable, "temporal is down")
				}
				return invoke(ctx, method, req, reply, cc, opts...)
			})}}})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), p.client.OperatorService(), testNamespace))

	p.agent = fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: p.ready.Load}, {State: string(kagent.StateCompleted), Text: "The budget test fails."}}
	})
	t.Cleanup(p.agent.Close)
	p.workflow = strings.ToLower(p.queue)
	wf := &v1alpha1.Workflow{}
	require.NoError(t, yaml.Unmarshal([]byte(`
spec:
  humanPolicies:
    reviewers: {users: [alice, watcher]}
  allowedStarters:
    policies: [reviewers]
    requests: [{text: "ship <issue:number>"}]
  steps:
    - name: ship
      approval: {policy: reviewers, title: "Ship ${{ input.issue }}?"}
`), wf))
	wf.Namespace, wf.Name = "team-a", p.workflow
	working := wf.DeepCopy()
	working.Name += "-works"
	working.Spec.AllowedStarters = nil
	working.Spec.Steps[0].Approval.Title = "Ship it?"
	working.Spec.Steps = append([]v1alpha1.Step{{Name: "work", Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "coder"}, Message: "Work."}}}, working.Spec.Steps...)
	def, err := compiler.Compile(working, 0)
	require.NoError(t, err)
	p.working = *def
	agent := &unstructured.Unstructured{}
	agent.SetGroupVersionKind(schema.GroupVersionKind{Group: "api.kagent.dev", Version: "v1alpha3", Kind: "Agent"})
	agent.SetNamespace("team-a")
	agent.SetName(p.workflow)
	p.kube = fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(wf, agent).WithStatusSubresource(&v1alpha1.EventSource{}).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, kube ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
			review, ok := obj.(*authorizationv1.SubjectAccessReview)
			if !ok {
				return kube.Create(ctx, obj, opts...)
			}
			names := map[string][]string{"readers": {"watcher"}, "chatevents": {"slack/CREVIEW", "slack/CTALK", "slack/direct"}, "chataccounts": {"slack"}}[review.Spec.ResourceAttributes.Resource]
			review.Status.Allowed = review.Spec.User == bridgeUser && slices.Contains(names, review.Spec.ResourceAttributes.Name) ||
				slices.Contains([]string{"alice", "erin", "dora"}, review.Spec.User) && review.Spec.ResourceAttributes.Resource == "conversations"
			return nil
		},
	}).Build()
	mux := http.NewServeMux()
	server := wiring.NewServer(p.onQueue(), p.queue, p.kube, inboxkey.Key, p.logger())
	server.Inbox.Tokens = inbox.Tokens{"bridge-token": {User: bridgeUser}, "alice-token": {User: "alice", Accounts: map[string]string{"github": "alice"}}}
	server.Inbox.People = p
	p.inbox = server.Inbox
	server.Routes(mux)
	p.server = otelhttp.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		p.asked = append(p.asked, r.URL.Path)
		p.mu.Unlock()
		if r.Method != http.MethodGet && r.Header.Get("Impersonate-User") == "watcher" {
			p.readerWrote.Store(true)
		}
		if broken := p.broken.Load(); broken != nil && (*broken)(w, r) {
			return
		}
		if clicks := r.URL.Path == "/v1/tasks/respond" || strings.HasSuffix(r.URL.Path, "/cancel"); clicks && p.slow.Load() {
			answer := httptest.NewRecorder()
			mux.ServeHTTP(answer, r)
			if answer.Code < http.StatusMultipleChoices {
				p.clicks.Add(1)
			}
			for p.slow.Load() {
				time.Sleep(20 * time.Millisecond)
			}
			w.WriteHeader(answer.Code)
			_, _ = answer.Body.WriteTo(w)
			return
		}
		mux.ServeHTTP(w, r)
	}), "server")
	t.Cleanup(func() { require.False(t, p.readerWrote.Load(), "the bridge only reads as a channel's reader") })
	p.token = tokenFile(t)
	p.address = "127.0.0.1:0"
	p.fs = newFakeSlack(t)
	p.fs.Next = int(wholePaths.Add(1)) * 10_000
	return p
}

// Lookup answers for alice from p.people, and fails while that holds neither a record nor a refusal.
func (p *wholePath) Lookup(_ context.Context, user string) (people.Answer, error) {
	answer := p.people.Load()
	switch {
	case answer == nil || user != "alice":
		return people.Answer{}, nil
	case *answer == people.Answer{}:
		return people.Answer{}, people.ErrNotListed
	}
	return *answer, nil
}

func (p *wholePath) Account(_ context.Context, account v1alpha1.Account) (people.Answer, error) {
	if accounts := p.accounts.Load(); accounts != nil {
		if answer, ok := (*accounts)[account]; ok {
			return answer, nil
		}
	}
	if account == alicesAccount {
		return record("alice", alicesAccount), nil
	}
	return people.Answer{}, nil
}

func (*wholePath) Groups(_ context.Context, p *v1alpha1.Person) ([]string, string, error) {
	var groups []string
	for _, g := range p.Spec.Groups {
		groups = append(groups, string(g))
	}
	return groups, "", nil
}

func (p *wholePath) Holds(_ context.Context, system v1alpha1.AccountSystem) (bool, error) {
	if accounts := p.accounts.Load(); accounts != nil {
		for account := range *accounts {
			if account.System == system {
				return true, nil
			}
		}
	}
	return false, nil
}

// run makes a failed wait end one part of the test.
func (p *wholePath) run(name string, part func(t *testing.T)) {
	whole := p.t
	whole.Run(name, func(t *testing.T) {
		p.t = t
		defer func() { p.t = whole }()
		part(t)
	})
}

func (p *wholePath) logger() *slog.Logger {
	return slog.New(tracing.LogHandler(slog.NewJSONHandler(&p.logs, nil)))
}

func (p *wholePath) onQueue() testutil.OnQueue {
	return testutil.OnQueue{Client: p.client, Queue: p.queue}
}

func (p *wholePath) threads() chatthread.Threads {
	return chatthread.Threads{Client: p.client, Queue: p.queue}
}

// serve starts the server, at the address it had before.
func (p *wholePath) serve() (stop func()) {
	p.t.Helper()
	l, err := net.Listen("tcp", p.address)
	require.NoError(p.t, err)
	p.address = l.Addr().String()
	srv := &http.Server{Handler: p.server}
	go func() { _ = srv.Serve(l) }()
	return func() { _ = srv.Close() }
}

// connect starts a bridge, and returns how the worker reaches it.
func (p *wholePath) connect() (bridge *chat.Client, stop func()) {
	p.t.Helper()
	before := p.fs.Connects()
	b := New(p.fs.web(), &Inbox{URL: "http://" + p.address, TokenFile: p.token, HTTP: HTTPClient(5 * time.Second)}, Config{
		Channels: []Channel{{Namespace: "team-a", Name: p.workflow, Channel: "CREVIEW", Reader: Reader{User: "watcher"}},
			{Namespace: "team-a", Name: p.working.Name, Channel: "CREVIEW", Reader: Reader{User: "watcher"}}},
		Agents:  map[string]Agent{"CTALK": {Namespace: "team-a", Name: p.workflow}, DirectMessages: {Namespace: "team-a", Name: p.workflow}},
		Connect: p.connectByEmail,
	}, p.logger())
	if p.lookEvery > 0 {
		b.lookEvery = p.lookEvery
	}
	p.bridge = b
	if p.talksInReview {
		b.config.Agents["CREVIEW"] = Agent{Namespace: "team-a", Name: p.workflow}
	}
	srv := httptest.NewServer((&chat.Handler{Bridge: b.Chat(), Tokens: onlyTheWorker{}, Worker: "bridge-token", Logger: p.logger()}).Routes())
	ctx, cancel := context.WithCancel(p.t.Context())
	done := make(chan error, 1)
	if p.secretFile != "" {
		requests := httptest.NewServer(b.Requests(p.secretFile))
		p.fs.Mu.Lock()
		p.fs.RequestURL, p.fs.SigningSecret = requests.URL, webhookSecret
		p.fs.Mu.Unlock()
		go func() { done <- b.Run(ctx, nil) }()
		return chat.NewClient(srv.URL, p.token, time.Minute, p.logger()), func() { cancel(); <-done; srv.Close(); requests.Close() }
	}
	go func() { done <- b.Run(ctx, p.fs.client()) }()
	p.eventually("a connection", func() bool { return p.fs.Connects() > before && p.fs.Connected() })
	return chat.NewClient(srv.URL, p.token, time.Minute, p.logger()), func() { cancel(); <-done; srv.Close() }
}

func (p *wholePath) work(bridge *chat.Client) (stop func()) {
	p.t.Helper()
	w := testutil.Worker(p.client, p.queue, worker.Options{WorkerStopTimeout: time.Millisecond})
	wiring.Register(w, &engine.Activities{Temporal: p.onQueue(), Kagent: &kagent.Client{BaseURL: p.agent.URL}}, inboxkey.Keys,
		&chatthread.Activities{Bridges: map[string]*chat.Client{"slack": bridge}, Threads: p.threads(), Retention: 24 * time.Hour})
	require.NoError(p.t, w.Start())
	return sync.OnceFunc(w.Stop)
}

func (p *wholePath) eventually(what string, is func() bool) {
	p.t.Helper()
	require.Eventually(p.t, is, testutil.Scale(2*time.Minute), 20*time.Millisecond, what)
}

// soon is for what a signal brings. Without one, a thread looks in minutes.
func (p *wholePath) soon(what string, is func() bool) {
	p.t.Helper()
	began := time.Now()
	require.Eventually(p.t, is, testutil.Scale(20*time.Second), 20*time.Millisecond, what)
	p.t.Logf("%s came after %s", what, time.Since(began).Round(100*time.Millisecond))
}

// humanSaid is something that a person wrote, with the envelope that Slack sends it in.
type humanSaid struct {
	ts, envelope string
	payload      any
}

func (p *wholePath) say(thread, user, text string) humanSaid {
	p.t.Helper()
	return p.sayIn("CREVIEW", thread, user, text)
}

func (p *wholePath) sayIn(channel, thread, user, text string) humanSaid {
	p.t.Helper()
	m := humanSaid{ts: p.fs.Add(fakeslack.Post{Channel: channel, Thread: thread, User: user, Text: text, Bot: fakeslack.Human})}
	msg := fakeslack.Message(p.fs.Sent(func(q fakeslack.Post) bool { return q.TS == m.ts })[0], false)
	msg["channel"] = channel
	m.payload = map[string]any{"type": "event_callback", "team_id": "T1", "event": msg}
	m.envelope = p.fs.Send("events_api", m.payload)
	return m
}

// ask has alice ask for a run, which nobody asked for before.
func (p *wholePath) ask() humanSaid {
	p.t.Helper()
	p.issue++
	return p.say("", "UALICE", fmt.Sprintf("<@%s> ship %d", fakeslack.BotUser, p.issue))
}

// untilAcked sends m again, as Slack does with what nobody acknowledged in three seconds.
func (p *wholePath) untilAcked(m humanSaid) {
	p.t.Helper()
	next := time.Now().Add(3 * time.Second)
	p.eventually("an acknowledgement of "+m.envelope, func() bool {
		if time.Now().After(next) {
			next = time.Now().Add(3 * time.Second)
			p.again(m, m.envelope, 1)
		}
		return p.fs.Acked(m.envelope)
	})
}

// looks is how often a bridge had the server's threads look for missed messages.
func (p *wholePath) looks() (n int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, path := range p.asked {
		if path == intake.MissedPath {
			n++
		}
	}
	return n
}

func (p *wholePath) again(m humanSaid, envelope string, attempt int) {
	p.fs.Mu.Lock()
	defer p.fs.Mu.Unlock()
	p.fs.Push(p.fs.Conn, envelope, "events_api", m.payload, attempt)
}

func (p *wholePath) place(ts string) chat.Place {
	return chat.Place{Service: service, Workspace: "T1", Channel: "CREVIEW", Thread: ts}
}

// shown waits for the task of the run that m asked for, and wants the thread to show one run and one task.
func (p *wholePath) shown(m humanSaid) fakeslack.Post {
	p.t.Helper()
	var runs, tasks []fakeslack.Post
	p.eventually("a task in the thread of "+m.ts, func() bool {
		in := p.fs.Sent(func(q fakeslack.Post) bool { return q.Method == "chat.postMessage" && q.Bot == "" && q.Thread == m.ts })
		runs = slices.DeleteFunc(slices.Clone(in), func(q fakeslack.Post) bool { return !strings.Contains(q.Text, "Run ID: ") })
		tasks = slices.DeleteFunc(in, func(q fakeslack.Post) bool { return !strings.HasPrefix(q.Text, "Ship ") })
		return len(tasks) > 0
	})
	require.Len(p.t, runs, 1)
	require.Len(p.t, tasks, 1)
	p.t.Cleanup(func() {
		_ = p.client.TerminateWorkflow(context.Background(), p.place(m.ts).ThreadID(), "", "the test is over")
	})
	return tasks[0]
}

// handled waits until the workflow of m's thread has gone through n events.
func (p *wholePath) handled(m humanSaid, n int, what string) {
	p.t.Helper()
	p.eventually(what, func() bool {
		got, done := 0, false
		history := p.client.GetWorkflowHistory(p.t.Context(), p.place(m.ts).ThreadID(), "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for history.HasNext() {
			e, err := history.Next()
			require.NoError(p.t, err)
			switch {
			case e.GetWorkflowExecutionSignaledEventAttributes().GetSignalName() == "event":
				got, done = got+1, false
			case e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
				done = true
			}
		}
		return got == n && done
	})
}

// TestWhatPeopleDoInSlackIsNotLost goes from Slack through the bridge and the server to a thread's workflow,
// and back through the worker and the bridge, while each of them fails.
func TestWhatPeopleDoInSlackIsNotLost(t *testing.T) {
	onBothTransports(t, whatPeopleDoInSlackIsNotLost)
}

func whatPeopleDoInSlackIsNotLost(t *testing.T, p *wholePath) {
	stopServer := p.serve()
	defer func() { stopServer() }()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	stopWorker := p.work(bridge)
	defer func() { stopWorker() }()

	p.run("a mention gets a run's thread", func(t *testing.T) {
		m := p.ask()
		p.untilAcked(m)
		card := p.shown(m)
		raw, err := json.Marshal(pressed(t, card, "UALICE", "Approve"))
		require.NoError(t, err)
		click := p.fs.Send("interactive", json.RawMessage(raw))
		p.eventually("an acknowledged click", func() bool { return p.fs.Acked(click) })
		p.handled(m, 2, "the message and the click")
		p.oneTrace(t, m)
	})

	// On a slow machine a click can take ackWithin to reach the server, but hardly each of ten.
	p.run("one of ten clicks is acknowledged in under 2.5 seconds", func(t *testing.T) {
		for range 10 {
			m := p.ask()
			p.untilAcked(m)
			card := p.shown(m)
			sent := time.Now()
			p.press(card, "Approve")
			if time.Since(sent) < ackWithin {
				return
			}
		}
		t.Fatalf("none was acknowledged within %s", ackWithin)
	})

	p.run("nothing for the bot", func(t *testing.T) {
		m := p.say("", "UALICE", "hunter lunch?")
		p.untilAcked(m)
		_, err := p.client.DescribeWorkflow(t.Context(), p.place(m.ts).ThreadID(), "")
		require.ErrorContains(t, err, "not found")
	})

	p.run("the same envelope twice", func(t *testing.T) {
		m := p.ask()
		p.untilAcked(m)
		p.shown(m)
		p.fs.Mu.Lock()
		p.fs.Acks[m.envelope] = false
		p.fs.Mu.Unlock()
		p.again(m, m.envelope, 1)
		p.untilAcked(m)
		p.handled(m, 2, "the same message twice")
		p.shown(m)
	})

	p.run("the server is down", func(t *testing.T) {
		stopServer()
		m := p.ask()
		p.unstored(m)
		stopServer = p.serve()
		p.untilAcked(m)
		p.shown(m)
	})

	p.run("Temporal is down", func(t *testing.T) {
		p.noTemporal.Store(true)
		m := p.ask()
		p.unstored(m)
		p.noTemporal.Store(false)
		p.untilAcked(m)
		p.shown(m)
	})

	p.run("no worker", func(t *testing.T) {
		stopWorker()
		m := p.ask()
		p.untilAcked(m)
		stopWorker = p.work(bridge)
		p.shown(m)
	})

	p.run("a worker that ends after the acknowledgement", func(t *testing.T) {
		m := p.ask()
		p.untilAcked(m)
		stopWorker()
		stopWorker = p.work(bridge)
		p.shown(m)
	})

	p.run("a click that the inbox doesn't answer", func(t *testing.T) {
		m := p.ask()
		p.untilAcked(m)
		raw, err := json.Marshal(pressed(t, p.shown(m), "UALICE", "Approve"))
		require.NoError(t, err)
		p.broken.Store(new(func(_ http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path != "/v1/tasks/respond" {
				return false
			}
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
			return true
		}))
		defer p.broken.Store(nil)
		click := p.fs.Send("interactive", json.RawMessage(raw))
		p.eventually("a note that nobody knows", func() bool {
			return len(p.fs.Sent(func(q fakeslack.Post) bool {
				return q.Thread == m.ts && q.User == "UALICE" && q.Text == answerUnconfirmed
			})) == 1
		})
		p.eventually("an acknowledged click", func() bool { return p.fs.Acked(click) })
	})

	p.run("a click whose event comes late", func(t *testing.T) {
		for _, label := range []string{"Approve", "Stop"} {
			m := p.ask()
			p.untilAcked(m)
			on := p.shown(m)
			if label == "Stop" {
				on = p.fs.Sent(func(q fakeslack.Post) bool { return q.Thread == m.ts && strings.Contains(q.Text, "Run ID: ") })[0]
			}
			_, id, _ := strings.Cut(p.fs.Sent(func(q fakeslack.Post) bool { return q.Thread == m.ts && strings.Contains(q.Text, "Run ID: ") })[0].Text, "Run ID: ")
			raw, err := json.Marshal(pressed(t, on, "UALICE", label))
			require.NoError(t, err)
			p.broken.Store(new(func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path != intake.EventsPath {
					return false
				}
				w.WriteHeader(http.StatusServiceUnavailable)
				return true
			}))
			sent := time.Now()
			click := p.fs.Send("interactive", json.RawMessage(raw))
			p.eventually("an acknowledged click", func() bool { return p.fs.Acked(click) })
			require.GreaterOrEqual(t, time.Since(sent), ackWithin)
			p.eventually("the end of the run", func() bool {
				run, err := p.client.DescribeWorkflow(t.Context(), strings.Fields(id)[0], "")
				return err == nil && run.RawResponse.GetWorkflowExecutionInfo().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
			})
			p.broken.Store(nil)
			p.handled(m, 2, "the message and the click on "+label)
		}
	})

	p.run("an event that the server refuses", func(t *testing.T) {
		before := series(t, "kw_slack_gave_up_total", "kind", lostEvent)
		p.broken.Store(new(func(w http.ResponseWriter, r *http.Request) bool {
			w.WriteHeader(http.StatusForbidden)
			return true
		}))
		defer p.broken.Store(nil)
		m := p.ask()
		p.unstored(m)
		p.eventually("a count of it", func() bool { return series(t, "kw_slack_gave_up_total", "kind", lostEvent) == before+1 })
	})

	p.run("what people write stays out of telemetry", func(t *testing.T) {
		m := p.say("", "UALICE", "<@"+fakeslack.BotUser+"> hunter lunch?")
		p.untilAcked(m)
		p.eventually("an answer", func() bool {
			return len(p.fs.Sent(func(q fakeslack.Post) bool { return q.Bot == "" && (q.Thread == m.ts || q.User == "UALICE") })) > 0
		})
		require.NotContains(t, p.logs.String(), "hunter")
		for _, s := range p.spans.Ended() {
			require.NotContains(t, fmt.Sprint(s.Name(), s.Attributes(), s.Events(), s.Status()), "hunter", s.Name())
		}
	})

	p.run("a run that nobody asked for in Slack", func(t *testing.T) {
		p.ready.Store(false)
		id := "run/team-a/" + p.working.Name + "/nightly"
		run, err := p.client.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: p.queue}, engine.RunWorkflowName, engine.RunInput{Definition: p.working, Input: map[string]any{}})
		require.NoError(t, err)
		var first []fakeslack.Post
		p.soon("the run's thread", func() bool {
			first = p.fs.Sent(func(q fakeslack.Post) bool { return strings.Contains(q.Text, "Run ID: "+id) })
			return len(first) > 0 && len(p.agent.Opens()) > 0
		})
		require.Empty(t, first[0].Thread)
		in := func(says string) []fakeslack.Post {
			return p.fs.Sent(func(q fakeslack.Post) bool {
				return q.Method == "chat.postMessage" && q.Thread == first[0].TS && strings.Contains(q.Text, says)
			})
		}
		p.ready.Store(true)
		p.soon("the task after the agent's step", func() bool { return len(in("Ship it?")) > 0 })
		raw, err := json.Marshal(pressed(t, in("Ship it?")[0], "UALICE", "Approve"))
		require.NoError(t, err)
		p.fs.Send("interactive", json.RawMessage(raw))
		require.NoError(t, run.Get(t.Context(), nil))
		p.soon("the end", func() bool { return len(in("done")) > 0 })
		require.Len(t, first, 1)
		require.Len(t, in("Ship it?"), 1)
		p.followsTheRun(id, first[0].TS)
	})

	p.run("a person interrupts the run's agent", func(t *testing.T) {
		p.ready.Store(false)
		opens, cancels := len(p.agent.Opens()), len(p.agent.Cancels())
		def := p.working
		def.Starters = &ir.Senders{Users: []string{"alice"}}
		id := "run/team-a/" + p.working.Name + "/interrupted"
		run, err := p.client.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: p.queue}, engine.RunWorkflowName, engine.RunInput{Definition: def, Input: map[string]any{}})
		require.NoError(t, err)
		var first []fakeslack.Post
		p.soon("the run's thread", func() bool {
			first = p.fs.Sent(func(q fakeslack.Post) bool { return strings.Contains(q.Text, "Run ID: "+id) })
			return len(first) > 0 && len(p.agent.Opens()) == opens+1
		})
		m := p.sayIn("CREVIEW", first[0].TS, "UALICE", "Use a channel.")
		p.untilAcked(m)
		told := func(says string) []fakeslack.Post {
			return p.fs.Sent(func(q fakeslack.Post) bool {
				return q.User == "UALICE" && q.Thread == first[0].TS && strings.Contains(q.Text, says)
			})
		}
		p.soon("the button", func() bool { return len(told("If you interrupt me")) == 1 })
		raw, err := json.Marshal(pressed(t, told("If you interrupt me")[0], "UALICE", "Interrupt now"))
		require.NoError(t, err)
		p.fs.Send("interactive", json.RawMessage(raw))
		p.soon("the agent's next turn", func() bool { return len(p.agent.Opens()) == opens+2 })
		require.Len(t, p.agent.Cancels(), cancels+1)
		require.Contains(t, fmt.Sprint(p.agent.Opens()[opens+1]), "Use a channel.")
		require.Equal(t, fmt.Sprintf("ctx-%d", opens), p.agent.Opens()[opens+1]["contextId"])
		p.soon("what became of the press", func() bool { return len(told("OK, I'll read your message next")) == 1 })
		p.ready.Store(true)
		require.NoError(t, p.client.CancelWorkflow(t.Context(), run.GetID(), ""))
		require.Error(t, run.Get(t.Context(), nil))
	})

	p.run("a reply at a decision goes to the agent that prepared it", func(t *testing.T) {
		p.ready.Store(true)
		opens := len(p.agent.Opens())
		approvers := ir.Policy{Users: []string{"alice", "watcher"}}
		def := ir.Definition{Version: ir.GraphVersion, Namespace: p.working.Namespace, Name: p.working.Name, Agent: p.workflow, MessagesTo: []string{"plan"}, Start: "plan", Stages: []ir.Stage{
			{Name: "plan", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: time.Hour, MaxVisits: 5, Agent: &ir.AgentStep{Agent: "planner", Message: "Plan.", ContinueFrom: "plan"}, Next: []ir.Transition{{To: "ship"}}},
			{Name: "ship", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour, MaxVisits: 5, Approval: &ir.ApprovalStep{Policy: approvers, Title: "Ship it?"}, Next: []ir.Transition{{To: ir.End}}},
		}}
		id := "run/team-a/" + p.working.Name + "/discussed"
		run, err := p.client.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: p.queue}, engine.RunWorkflowName, engine.RunInput{Definition: def, Input: map[string]any{}})
		require.NoError(t, err)
		root := ""
		in := func(says string) []fakeslack.Post {
			return p.fs.Sent(func(q fakeslack.Post) bool {
				return q.Method == "chat.postMessage" && q.Bot == "" && q.Thread == root && strings.Contains(q.Text, says)
			})
		}
		p.soon("the decision", func() bool {
			for _, q := range p.fs.Sent(func(q fakeslack.Post) bool { return strings.Contains(q.Text, "Run ID: "+id) }) {
				root = q.TS
			}
			return root != "" && len(in("Ship it?")) == 1
		})

		p.ready.Store(false)
		m := p.sayIn("CREVIEW", root, "UALICE", "is it safe?")
		p.untilAcked(m)
		p.soon("the reply at the planner", func() bool { return len(p.agent.Opens()) == opens+2 })
		require.Contains(t, fmt.Sprint(p.agent.Opens()[opens+1]), "is it safe?")
		require.Equal(t, fmt.Sprintf("ctx-%d", opens), p.agent.Opens()[opens+1]["contextId"], "the planner goes on in its session")
		p.soon("what the thread says of it", func() bool {
			return len(in("I'm reading a message about this first.")) == 1
		})
		require.NotContains(t, fmt.Sprint(in("message")), "Send my message")
		p.again(m, "again-"+m.envelope, 1)
		p.eventually("an acknowledgement of the same message", func() bool { return p.fs.Acked("again-" + m.envelope) })

		p.ready.Store(true)
		p.soon("the next decision", func() bool { return len(in("Ship it?")) == 2 })
		raw, err := json.Marshal(pressed(t, in("Ship it?")[1], "UALICE", "Approve"))
		require.NoError(t, err)
		p.fs.Send("interactive", json.RawMessage(raw))
		require.NoError(t, run.Get(t.Context(), nil))
		p.soon("the end", func() bool { return len(in("done")) > 0 })
		require.Len(t, p.agent.Opens(), opens+2, "the planner has the reply once")
		_, err = p.client.DescribeWorkflow(t.Context(), engine.RunConversationKey("team-a", p.workflow, id).ID(), "")
		require.ErrorContains(t, err, "not found", "the run's agent isn't asked")
		require.Len(t, in("your message"), 1)
	})

	p.run("an agent's answer", func(t *testing.T) {
		p.ready.Store(false)
		opens := len(p.agent.Opens())
		m := p.sayIn("CTALK", "", "UALICE", "<@"+fakeslack.BotUser+"> why is it red?")
		p.untilAcked(m)
		p.eventually("the agent to work", func() bool { return len(p.agent.Opens()) == opens+1 })
		// The thread has read the open turn, and reads it again in minutes, unless the conversation signals.
		time.Sleep(2 * time.Second)
		p.ready.Store(true)
		answers := func() []fakeslack.Post {
			return p.fs.Sent(func(q fakeslack.Post) bool {
				return q.Method == "chat.postMessage" && q.Thread == m.ts && strings.Contains(q.Text, "The budget test fails.")
			})
		}
		p.soon("the answer", func() bool { return len(answers()) > 0 })
		require.Len(t, answers(), 1)
	})

	p.run("two bridges", func(t *testing.T) {
		first := p.reach()
		_, stop := p.connect()
		defer stop()
		p.eventually("a second connection", func() bool { return p.reach() != first })
		m := p.ask()
		p.pushTo(first, "to-the-first", m)
		p.eventually("both acknowledge", func() bool { return p.fs.Acked("to-the-first") && p.fs.Acked(m.envelope) })
		p.handled(m, 2, "the message from both bridges")
		p.shown(m)
	})

	p.mu.Lock()
	defer p.mu.Unlock()
	require.NotContains(t, p.asked, "/v1/runs", "the bridge still looks for runs itself")
}

// unstored waits until the bridge has given up on m, and wants no acknowledgement.
func (p *wholePath) unstored(m humanSaid) {
	p.t.Helper()
	span := ""
	p.eventually("a failed try", func() bool {
		for _, s := range p.spans.Ended() {
			if s.Name() == "slack event" && attrsOf(s)["slack.message"] == m.ts {
				span = attrsOf(s)["slack.outcome"]
			}
		}
		return span != ""
	})
	require.Equal(p.t, failed, span)
	require.False(p.t, p.fs.Acked(m.envelope))
}

func attrsOf(s sdktrace.ReadOnlySpan) map[string]string {
	out := map[string]string{}
	for _, a := range s.Attributes() {
		out[string(a.Key)] = a.Value.String()
	}
	return out
}

// oneTrace wants the bot's post in the trace of the event that brought m, the log lines of its way in it too,
// and the message's text in neither.
func (p *wholePath) oneTrace(t *testing.T, m humanSaid) {
	t.Helper()
	trace := ""
	names := map[string]bool{}
	for _, s := range p.spans.Ended() {
		if s.Name() == "slack event" && attrsOf(s)["slack.message"] == m.ts {
			trace = s.SpanContext().TraceID().String()
		}
	}
	require.NotEmpty(t, trace)
	for _, s := range p.spans.Ended() {
		if s.SpanContext().TraceID().String() == trace {
			names[s.Name()] = true
		}
	}
	for _, name := range []string{"slack event", "POST " + intake.EventsPath, "chat event", "RunActivity:PostMessage", "chat serve post"} {
		require.True(t, names[name], "%s isn't in the trace, which has %v", name, names)
	}
	p.fs.Mu.Lock()
	posted := slices.ContainsFunc(p.fs.Traceparents, func(c string) bool {
		return strings.HasPrefix(c, "/api/chat.postMessage ") && strings.Contains(c, trace)
	})
	p.fs.Mu.Unlock()
	require.True(t, posted, "the post is in another trace")
	require.True(t, slices.ContainsFunc(strings.Split(p.logs.String(), "\n"), func(line string) bool {
		return strings.Contains(line, `"msg":"chat event"`) && strings.Contains(line, m.ts) && strings.Contains(line, trace)
	}), "no log line leads to the trace")
}

// followsTheRun wants the trace to lead from the run id to the post in the thread at ts that says how the run ended.
// An earlier post can come from the thread's first read, before the run's first signal gets there. Slack shows a post
// before its span ends.
func (p *wholePath) followsTheRun(id, ts string) {
	p.t.Helper()
	p.soon("the trace of the last post", func() bool {
		spans := map[string]sdktrace.ReadOnlySpan{}
		var last sdktrace.ReadOnlySpan
		for _, s := range p.spans.Ended() {
			spans[s.SpanContext().SpanID().String()] = s
			if attrs := attrsOf(s); s.Name() == "chat post" && attrs["chat.thread"] == ts && attrs["chat.post"] == "closed" {
				last = s
			}
		}
		if last == nil {
			return false
		}
		call := spans[last.Parent().SpanID().String()]
		if call == nil || call.Name() != "chat thread post" {
			return false
		}
		from := spans[call.Parent().SpanID().String()]
		return from != nil && from.Name() == "RunWorkflow:"+engine.RunWorkflowName && attrsOf(from)["temporalWorkflowID"] == id
	})
}

// TestTheBridgeSendsAnEventAgain has a server that fails, refuses and takes an event.
func TestTheBridgeSendsAnEventAgain(t *testing.T) {
	token := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(token, []byte("bridge-token"), 0o600))
	const ok, down, no = http.StatusOK, http.StatusServiceUnavailable, http.StatusForbidden
	for _, c := range []struct {
		name, channel string
		answers       []int
		calls, status int
	}{
		{"a server that starts again", "C1", []int{down, down, ok}, 3, 0},
		{"a refusal", "C1", []int{no, ok}, 1, no},
		{"direct messages", "D1", []int{ok}, 1, 0},
		{"a channel that nobody configured, which the server decides on", "C2", []int{ok}, 1, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			calls := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(c.answers[calls])
				calls++
				_, _ = w.Write([]byte("{}"))
			}))
			defer srv.Close()
			agents := map[string]Agent{"C1": {Namespace: "team-a", Name: "coder"}, DirectMessages: {Namespace: "team-a", Name: "coder"}}
			b := New(nil, &Inbox{URL: srv.URL, TokenFile: token, HTTP: srv.Client()}, Config{Agents: agents}, slog.New(slog.DiscardHandler))
			err := b.Chat().Deliver(t.Context(), chat.Event{Kind: chat.Written, Place: chat.Place{Channel: c.channel}})
			require.Equal(t, c.status, statusOf(err))
			require.Equal(t, c.status != 0, err != nil)
			require.Equal(t, c.calls, calls)
		})
	}
}

// TestAMessageThatNoThreadTakes is longer than Slack lets one be. Slack's own 40,000 characters fit, whatever they are.
func TestAMessageThatNoThreadTakes(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	gaveUp := series(t, "kw_slack_gave_up_total", "kind", lostEvent)
	bot := "<@" + fakeslack.BotUser + "> "
	told := func(text string) []fakeslack.Post {
		return p.fs.Sent(func(q fakeslack.Post) bool { return q.Method == "chat.postEphemeral" && q.Text == text })
	}
	for _, c := range []string{"&lt;", "&amp;", `"`, `\`, "\x01", "\U0001F600"} {
		m := p.say("", "UALICE", bot+strings.Repeat(c, 39_980))
		p.untilAcked(m)
		p.handled(m, 1, "a message of "+c)
	}
	require.Empty(t, told(tooLong))

	p.untilAcked(p.say("", "UALICE", strings.Repeat("\x01", 50_000)))
	require.Empty(t, told(tooLong), "it isn't for the bot")
	p.untilAcked(p.say("", "UALICE", bot+strings.Repeat("\x01", 50_000)))
	require.Len(t, told(tooLong), 1)
	require.Equal(t, "UALICE", told(tooLong)[0].User)
	require.Empty(t, told(tooLong)[0].Thread, "a note about a first message goes to the channel, which a thread without replies would hide")
	require.InDelta(t, gaveUp, series(t, "kw_slack_gave_up_total", "kind", lostEvent), 0)
}

// TestAClickThatTheInboxTakesSlowly has the inbox answer the bridge only after the bridge acknowledged the click. The
// thread names who clicked.
func TestAClickThatTheInboxTakesSlowly(t *testing.T) {
	p := newWholePath(t)
	stopServer := p.serve()
	defer stopServer()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	for _, label := range []string{"Approve", "Stop"} {
		p.run(label, func(t *testing.T) {
			m := p.ask()
			p.untilAcked(m)
			card := p.shown(m)
			if label == "Stop" {
				card = p.fs.Sent(func(q fakeslack.Post) bool { return q.Thread == m.ts && strings.Contains(q.Text, "Run ID: ") })[0]
			}
			raw, err := json.Marshal(pressed(t, card, "UALICE", label))
			require.NoError(t, err)
			p.slow.Store(true)
			click := p.fs.Send("interactive", json.RawMessage(raw))
			p.eventually("an acknowledged click", func() bool { return p.fs.Acked(click) })
			p.slow.Store(false)
			p.soon("who clicked "+label, func() bool {
				return len(p.fs.Sent(func(q fakeslack.Post) bool {
					return q.Thread == m.ts && strings.Contains(q.Text, "<@UALICE>")
				})) > 0
			})
		})
	}
}

// TestABridgeThatStopsDuringAClick gives nothing up. The inbox has the answer, and the thread shows it.
func TestABridgeThatStopsDuringAClick(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	stopWork := p.work(bridge)
	m := p.ask()
	p.untilAcked(m)
	card := p.shown(m)
	p.eventually("a thread at rest", func() bool { return testutil.Idle(t.Context(), p.client, p.place(m.ts).ThreadID()) })
	raw, err := json.Marshal(pressed(t, card, "UALICE", "Approve"))
	require.NoError(t, err)
	p.slow.Store(true)
	gaveUp := strings.Count(p.logs.String(), `"msg":"gave up"`)
	p.fs.Send("interactive", json.RawMessage(raw))
	p.eventually("the click in the inbox", func() bool { return p.clicks.Load() == 1 })
	stopBridge()
	stopWork()
	p.slow.Store(false)
	require.Equal(t, gaveUp, strings.Count(p.logs.String(), `"msg":"gave up"`))
	bridge, stopBridge = p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	p.eventually("the answer", func() bool {
		return slices.ContainsFunc(p.fs.Sent(func(q fakeslack.Post) bool { return q.TS == card.TS || q.Thread == m.ts }), func(q fakeslack.Post) bool { return strings.Contains(q.Text, "pproved") })
	})
}
