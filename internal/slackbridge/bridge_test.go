package slackbridge

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	temporalinterceptor "go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"
	authorizationv1 "k8s.io/api/authorization/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// onQueue starts every workflow on the test's own task queue.
type onQueue struct {
	client.Client
	queue string
}

func (c onQueue) ExecuteWorkflow(ctx context.Context, o client.StartWorkflowOptions, wf any, args ...any) (client.WorkflowRun, error) {
	o.TaskQueue = c.queue
	return c.Client.ExecuteWorkflow(ctx, o, wf, args...)
}

func (c onQueue) NewWithStartWorkflowOperation(o client.StartWorkflowOptions, wf any, args ...any) client.WithStartWorkflowOperation {
	o.TaskQueue = c.queue
	return c.Client.NewWithStartWorkflowOperation(o, wf, args...)
}

// testNamespace is this package's Temporal namespace. The inbox lists one page of running
// runs, as TestListRunsReadsRunningAndRecentlyClosedRuns shows. The bridge opens no thread
// for a run past that page, so in a shared namespace another package's runs can hide ours.
var testNamespace = cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow-test-slackbridge")

const bridgeUser = "system:serviceaccount:kw:slack-bridge"

// grant is the bridge's impersonate grant: the people and peoplegroups it names by
// resourceNames, as the chart renders it. The fake API server answers each
// SubjectAccessReview from it.
func grant(people, groups []string) ctrlclient.Client {
	return fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			review := obj.(*authorizationv1.SubjectAccessReview)
			attrs := review.Spec.ResourceAttributes
			names := map[string][]string{"people": people, "peoplegroups": groups}[attrs.Resource]
			review.Status.Allowed = review.Spec.User == bridgeUser && attrs.Group == "inbox.kworkflow.dev" &&
				attrs.Verb == "impersonate" && slices.Contains(names, attrs.Name)
			return nil
		},
	}).Build()
}

// TestBridge runs the bridge against a fake Slack and the real inbox handler on the Temporal
// dev server. People start runs, reply in their threads and answer their tasks from Slack.
func TestBridge(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{Namespace: testNamespace, DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), testNamespace))
	queue := testutil.Queue(t)
	w := worker.New(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	// The Workflow's name is unique to the test, because Temporal keeps run IDs.
	name := strings.ToLower(queue)
	wf := &v1alpha1.Workflow{}
	require.NoError(t, yaml.Unmarshal([]byte(`
spec:
  humanPolicies:
    reviewers: {users: [alice, mallory], groups: [reviewers]}
  allowedStarters: {policies: [reviewers]}
  start: review
  stages:
    review:
      approval: {policy: reviewers, title: "Review ${{ input.issue }}?"}
      next: [{to: ship}]
    ship:
      approval: {policy: reviewers, title: "Ship <!channel>?"}
      next: [{to: end}]
`), wf))
	wf.Namespace, wf.Name = "team-a", name
	ib := &inbox.Inbox{
		Temporal:      onQueue{tc, queue},
		Tokens:        inbox.Tokens{"bridge-token": {User: bridgeUser}},
		Impersonation: &inbox.Impersonators{Kube: grant([]string{"alice", "bob", "watcher"}, []string{"reviewers"})},
		Workflows:     fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(wf).Build(),
		SigningKey:    inboxkey.Key,
		Logger:        slog.New(slog.DiscardHandler),
	}
	mux := http.NewServeMux()
	ib.Routes(mux)
	inboxServer := httptest.NewServer(mux)
	t.Cleanup(inboxServer.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("bridge-token\n"), 0o600))

	const team, alice, bob, mallory, eve = "T1", "UALICE", "UBOB", "UMALLORY", "UEVE"
	config := Config{
		People: map[string]Person{
			"slack:T1/UALICE": {User: "alice"},
			// Mapped, but in no policy of the Workflow.
			"slack:T1/UBOB": {User: "bob"},
			// Mapped and in the policy, but the bridge's grant doesn't name her.
			"slack:T1/UMALLORY": {User: "mallory"},
		},
		Channels: []Channel{{Namespace: "team-a", Name: name, Channel: "CREVIEW", Reader: Person{User: "watcher", Groups: []string{"reviewers"}}}},
	}
	slackFake := newFakeSlack(t)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	bridge := New(slack.New("xoxb-test", slack.OptionAPIURL(slackFake.URL+"/api/")),
		&Inbox{URL: inboxServer.URL, TokenFile: tokenFile, HTTP: inboxServer.Client()}, config, 100*time.Millisecond, slog.New(slog.DiscardHandler))
	go func() { done <- bridge.Run(ctx, slackFake.client()) }()
	t.Cleanup(func() {
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
	require.Eventually(t, slackFake.Connected, testutil.Scale(10*time.Second), 10*time.Millisecond)
	eventually := func(what string, cond func(c *assert.CollectT)) {
		t.Helper()
		require.EventuallyWithT(t, cond, testutil.Scale(30*time.Second), 50*time.Millisecond, what)
	}

	commandIn := func(teamID, user, text, trigger string) string {
		before := len(slackFake.CommandReplies())
		id := slackFake.Send("slash_commands", map[string]any{"command": "/kw", "text": text, "team_id": teamID, "user_id": user,
			"channel_id": "CREVIEW", "response_url": slackFake.URL + "/response", "trigger_id": trigger})
		var reply string
		eventually("a reply to "+text, func(c *assert.CollectT) {
			assert.True(c, slackFake.Acked(id), "acknowledged")
			replies := slackFake.CommandReplies()
			if assert.Greater(c, len(replies), before) {
				reply = replies[before]
			}
		})
		return reply
	}
	command := func(user, text string) string { return commandIn(team, user, text, text+user+time.Now().String()) }
	runID := regexp.MustCompile("`(run/[^`]+)`")
	start := func(issue string) string {
		reply := commandIn(team, alice, "start team-a/"+name+` {"issue": "`+issue+`"}`, "trigger-"+issue)
		m := runID.FindStringSubmatch(reply)
		require.NotNil(t, m, reply)
		return m[1]
	}
	// thread waits for run's thread and returns its timestamp.
	thread := func(run string) string {
		var ts string
		eventually("a thread for "+run, func(c *assert.CollectT) {
			parents := slackFake.Sent(func(p fakeslack.Post) bool { return p.Thread == "" && strings.Contains(p.Text, run) })
			if assert.Len(c, parents, 1) {
				ts = parents[0].TS
				assert.Equal(c, "CREVIEW", parents[0].Channel)
			}
		})
		return ts
	}
	inThread := func(ts, method string) []fakeslack.Post {
		return slackFake.Sent(func(p fakeslack.Post) bool { return p.Thread == ts && p.Method == method })
	}
	texts := func(ts string) []string {
		var out []string
		for _, p := range inThread(ts, "chat.postMessage") {
			out = append(out, p.Text)
		}
		return out
	}
	// task waits for the task titled title in the thread at ts, and returns its buttons.
	task := func(ts, title string) []*slack.ButtonBlockElement {
		var buttons []*slack.ButtonBlockElement
		eventually("task "+title, func(c *assert.CollectT) {
			for _, p := range inThread(ts, "chat.postMessage") {
				if p.Text == title && len(p.Blocks.BlockSet) == 2 {
					for _, e := range p.Blocks.BlockSet[1].(*slack.ActionBlock).Elements.ElementSet {
						buttons = append(buttons, e.(*slack.ButtonBlockElement))
					}
				}
			}
			assert.NotEmpty(c, buttons)
		})
		return buttons
	}
	// click is user, of the workspace userTeam, clicking button in a channel of team.
	// The container names the thread at ts.
	click := func(userTeam, user, ts string, button *slack.ButtonBlockElement) {
		id := slackFake.Send("interactive", map[string]any{"type": "block_actions", "team": map[string]string{"id": team},
			"user": map[string]string{"id": user, "team_id": userTeam}, "container": map[string]string{"channel_id": "CREVIEW", "thread_ts": ts},
			"actions": []map[string]string{{"type": "button", "block_id": "task", "action_id": button.ActionID, "value": button.Value}}})
		eventually("acknowledged", func(c *assert.CollectT) { assert.True(c, slackFake.Acked(id)) })
	}
	sentMessages := 0
	reply := func(teamID, user, ts, text, subtype string) string {
		sentMessages++
		msgTS := fmt.Sprintf("1700000001.%06d", sentMessages)
		slackFake.Send("events_api", map[string]any{"type": "event_callback", "team_id": teamID, "event": map[string]any{
			"type": "message", "subtype": subtype, "channel": "CREVIEW", "user": user, "text": text, "ts": msgTS, "thread_ts": ts}})
		return msgTS
	}
	// toldOnly waits for a message in the thread at ts that only user sees, containing want.
	toldOnly := func(ts, user, want string) {
		eventually(user+" is told "+want, func(c *assert.CollectT) {
			told := slackFake.Sent(func(p fakeslack.Post) bool {
				return p.Method == "chat.postEphemeral" && p.Thread == ts && p.User == user && strings.Contains(p.Text, want)
			})
			assert.Len(c, told, 1)
		})
	}

	first, second := start("one"), start("two")
	require.NotEqual(t, first, second)
	require.Equal(t, first, start("one"), "a retry with the same trigger ID starts no second run")
	firstTS, secondTS := thread(first), thread(second)

	for _, ts := range []string{firstTS, secondTS} {
		task(ts, map[string]string{firstTS: "Review one?", secondTS: "Review two?"}[ts])
	}
	labels := []string{}
	for _, b := range task(firstTS, "Review one?") {
		labels = append(labels, b.Text.Text)
	}
	require.Equal(t, []string{"Approve", "Reject"}, labels)
	task(secondTS, "Review two?")

	listed := command(alice, "runs")
	require.Contains(t, listed, first)
	require.Contains(t, listed, second)
	require.Contains(t, command(eve, "runs"), "can't match your Slack account")
	// Only the workspace's own users can run a command, so team_id is the user's workspace.
	require.Contains(t, commandIn("T9", alice, "runs", "runs-T9"), "can't match your Slack account")
	require.Contains(t, command(alice, "start team-a/"+name+"/runs"), "Usage")
	require.Contains(t, command(alice, "start ../runs"), "Usage")

	for _, r := range [][2]string{{"please check &lt;the tests&gt;", ""}, {"to the channel too", "thread_broadcast"}, {"with a file", "file_share"}} {
		msgTS := reply(team, alice, firstTS, r[0], r[1])
		eventually("an answer", func(c *assert.CollectT) { assert.Contains(c, answered(slackFake), msgTS) })
	}
	require.Equal(t, []engine.Message{
		{From: "alice", Via: bridgeUser, Text: "please check <the tests>"},
		{From: "alice", Via: bridgeUser, Text: "to the channel too"},
		{From: "alice", Via: bridgeUser, Text: "with a file"},
	}, messages(t, tc, first))
	reply(team, alice, firstTS, "", "file_share")
	eventually("an answer to a file", func(c *assert.CollectT) {
		assert.Contains(c, texts(firstTS), "I'm waiting for a decision: *review*. A reply here doesn't decide it. <@UALICE>, "+noText)
	})

	reply(team, eve, secondTS, "let me in", "")
	toldOnly(secondTS, eve, "can't match your Slack account")
	// Alice's user ID, but in another workspace.
	reply("T9", alice, secondTS, "let me in", "")
	toldOnly(secondTS, alice, "can't match your Slack account")
	require.Empty(t, messages(t, tc, second))

	approve := task(firstTS, "Review one?")[0]
	click(team, eve, firstTS, approve)
	toldOnly(firstTS, eve, "can't match your Slack account")
	click(team, bob, firstTS, approve)
	toldOnly(firstTS, bob, "I couldn't take your answer")
	click(team, mallory, firstTS, approve)
	toldOnly(firstTS, mallory, "not allowed to impersonate mallory")
	// Alice's user ID, but in another workspace, through Slack Connect.
	click("T9", alice, firstTS, approve)
	toldOnly(firstTS, alice, "can't match your Slack account")
	require.NotContains(t, strings.Join(texts(firstTS), "\n"), "approved")

	// The container names the other run's thread, but the answer goes to the task's own.
	click(team, alice, secondTS, approve)
	eventually("the answer and the next stage", func(c *assert.CollectT) {
		got := texts(firstTS)
		assert.Contains(c, got, ended("Review one?", "<@UALICE> approved."))
		assert.Contains(c, got, "Ship &lt;!channel&gt;?")
	})
	task(firstTS, "Ship &lt;!channel&gt;?")
	click(team, alice, firstTS, approve)
	toldOnly(firstTS, alice, "already decided")
	// The second run still waits on its own review.
	require.NotContains(t, texts(secondTS), "Ship &lt;!channel&gt;?")

	click(team, alice, secondTS, task(secondTS, "Review two?")[1])
	eventually("the end of the run", func(c *assert.CollectT) {
		assert.Contains(c, texts(secondTS), "<@UALICE> said no to *review*, so I've stopped.")
	})

	time.Sleep(10 * bridge.interval)
	for _, ts := range []string{firstTS, secondTS} {
		got := texts(ts)
		seen := map[string]int{}
		for _, text := range got {
			if !strings.Contains(text, "I'll pass your message") {
				seen[text]++
			}
		}
		for text, n := range seen {
			require.Equal(t, 1, n, "%q in %v", text, got)
		}
	}
	require.Len(t, slackFake.Sent(func(p fakeslack.Post) bool { return p.Thread == "" && p.Method == "chat.postMessage" }), 2, "one thread per run")
	require.ElementsMatch(t, []string{ended("Review two?", "<@UALICE> rejected."), "<@UALICE> said no to *review*, so I've stopped."}, texts(secondTS))
}

// messages are the messages run accepted, from its history.
func messages(t *testing.T, tc client.Client, run string) []engine.Message {
	t.Helper()
	var out []engine.Message
	it := tc.GetWorkflowHistory(t.Context(), run, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for it.HasNext() {
		event, err := it.Next()
		require.NoError(t, err)
		input := event.GetWorkflowExecutionUpdateAcceptedEventAttributes().GetAcceptedRequest().GetInput()
		if input.GetName() != engine.MessageUpdate {
			continue
		}
		var msg engine.Message
		require.NoError(t, engine.DataConverter().FromPayloads(input.GetArgs(), &msg))
		out = append(out, msg)
	}
	return out
}

// onInbox starts a bridge on the real inbox handler, with alice of T1 mapped and watcher
// reading channel C1 for the Workflow name, and a run of stages from the first, or of a
// one-approval graph assigned to alice and watcher. The worker runs acts.
func onInbox(t *testing.T, acts *engine.Activities, messagesTo []string, stages ...ir.Stage) (*Bridge, *fakeSlack, client.Client) {
	tracer, err := engine.NewTracingInterceptor(nil)
	require.NoError(t, err)
	tc := testutil.Temporal(t, client.Options{Namespace: testNamespace, DataConverter: engine.DataConverter(), Interceptors: []temporalinterceptor.ClientInterceptor{tracer}})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), testNamespace))
	queue := testutil.Queue(t)
	w := worker.New(tc, queue, worker.Options{})
	engine.Register(w, acts, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	name := strings.ToLower(queue)
	ib := &inbox.Inbox{Temporal: tc, Tokens: inbox.Tokens{"bridge-token": {User: bridgeUser}},
		Impersonation: &inbox.Impersonators{Kube: grant([]string{"alice", "watcher"}, nil)},
		SigningKey:    inboxkey.Key, Logger: slog.New(slog.DiscardHandler)}
	mux := http.NewServeMux()
	ib.Routes(mux)
	srv := httptest.NewServer(otelhttp.NewHandler(mux, "inbox"))
	t.Cleanup(srv.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("bridge-token"), 0o600))
	fs := newFakeSlack(t)
	b := New(slack.New("xoxb-test", slack.OptionAPIURL(fs.URL+"/api/")),
		&Inbox{URL: srv.URL, TokenFile: tokenFile, HTTP: srv.Client()},
		Config{People: map[string]Person{"slack:T1/UALICE": {User: "alice"}},
			Channels: []Channel{{Namespace: "team-a", Name: name, Channel: "C1", Reader: Person{User: "watcher"}}}},
		time.Second, slog.New(slog.DiscardHandler))

	if len(stages) == 0 {
		stages = []ir.Stage{{Name: "review", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour, MaxVisits: 1,
			Approval: &ir.ApprovalStep{Policy: ir.Policy{Users: []string{"alice", "watcher"}}, Title: "One?"},
			Next:     []ir.Transition{{To: ir.End}}}}
	}
	def := ir.Definition{Version: ir.GraphVersion, Namespace: "team-a", Name: name, Digest: "sha256:test", MessagesTo: messagesTo, Start: stages[0].Name, Stages: stages}
	_, err = tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: engine.RunID("team-a", name, "1"), TaskQueue: queue},
		engine.RunWorkflowName, engine.RunInput{Definition: def, Initiator: "dave", InitiatorSystem: engine.SystemKubernetes})
	require.NoError(t, err)
	return b, fs, tc
}

// TestRunStartedBeforeTheBridge is a restart: the run started before the bridge and still
// waits on a task, so the bridge opens its thread and posts the task.
func TestRunStartedBeforeTheBridge(t *testing.T) {
	b, fs, _ := onInbox(t, &engine.Activities{}, nil)
	b.started = time.Now().Add(time.Hour)
	require.Eventually(t, func() bool {
		b.pollOnce(t.Context())
		return slices.Contains(threadTexts(fs), "One?")
	}, testutil.Scale(30*time.Second), 100*time.Millisecond, "the task reaches Slack")
}

// TestNoTaskPostAfterItsDecision is a task post Slack stored though the call failed, and
// alice's click on it. The HumanTask child stays open while Notify runs, so the inbox
// still lists the task after the decision. The thread posts no live copy after the note.
func TestNoTaskPostAfterItsDecision(t *testing.T) {
	release := make(chan struct{})
	notify := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(notify.Close)
	defer close(release)
	b, fs, _ := onInbox(t, &engine.Activities{NotifyURL: notify.URL}, nil)

	var mu sync.Mutex
	var stored *fakeslack.Post
	fs.Mu.Lock()
	fs.Fail = func(p fakeslack.Post) bool {
		mu.Lock()
		defer mu.Unlock()
		if stored != nil || p.Thread == "" || len(p.Blocks.BlockSet) != 2 {
			return false
		}
		stored = &p
		fs.Posts = append(fs.Posts, p)
		return true
	}
	fs.Mu.Unlock()
	require.Eventually(t, func() bool {
		b.pollOnce(t.Context())
		mu.Lock()
		defer mu.Unlock()
		return stored != nil
	}, testutil.Scale(30*time.Second), 100*time.Millisecond, "a task post")
	b.HandleInteraction(t.Context(), approveOn(*stored))
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())

	require.Equal(t, []string{"*One?* <@UALICE> approved."}, visible(fs))
}

// TestBridgeRestart restarts the bridge while a run waits on a task. The new bridge reuses
// the run's thread: a reply in it reaches the run, a click on the task posted before the
// restart says in the thread who decided, and nothing is posted twice.
func TestBridgeRestart(t *testing.T) {
	old, fs, tc := onInbox(t, &engine.Activities{}, nil)
	require.Eventually(t, func() bool {
		old.pollOnce(t.Context())
		return slices.Contains(threadTexts(fs), "One?")
	}, testutil.Scale(30*time.Second), 100*time.Millisecond, "the task reaches Slack")
	parents := fs.Sent(func(p fakeslack.Post) bool { return p.Method == "chat.postMessage" && p.Thread == "" })
	require.Len(t, parents, 1)
	_, id, _ := strings.Cut(parents[0].Text, "\nRun ID: ")
	run := strings.Trim(id, "`")

	fs.Mu.Lock()
	fs.Calls = map[string]int{}
	fs.Mu.Unlock()
	restarted := New(old.slack, old.inbox, old.config, 100*time.Millisecond, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- restarted.Run(ctx, fs.client()) }()
	t.Cleanup(func() {
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
	require.Eventually(t, fs.Connected, testutil.Scale(10*time.Second), 10*time.Millisecond)

	const msgTS = "1700000001.000001"
	fs.Send("events_api", map[string]any{"type": "event_callback", "team_id": "T1", "event": map[string]any{
		"type": "message", "channel": "C1", "user": "UALICE", "text": "still there?", "ts": msgTS, "thread_ts": parents[0].TS}})
	require.Eventually(t, func() bool {
		return slices.Contains(answered(fs), msgTS)
	}, testutil.Scale(10*time.Second), 10*time.Millisecond, "the run takes a reply in its old thread")
	require.Equal(t, []engine.Message{{From: "alice", Via: bridgeUser, Text: "still there?"}}, messages(t, tc, run))

	tasks := fs.Sent(func(p fakeslack.Post) bool { return p.Text == "One?" && len(p.Blocks.BlockSet) == 2 })
	require.Len(t, tasks, 1)
	fs.Send("interactive", map[string]any{"type": "block_actions", "team": map[string]string{"id": "T1"},
		"user": map[string]string{"id": "UALICE", "team_id": "T1"}, "container": map[string]string{"channel_id": "C1", "thread_ts": parents[0].TS},
		"actions": []map[string]string{{"type": "button", "block_id": "task", "action_id": "answer-0",
			"value": tasks[0].Blocks.BlockSet[1].(*slack.ActionBlock).Elements.ElementSet[0].(*slack.ButtonBlockElement).Value}}})
	require.Eventually(t, func() bool {
		return strings.HasPrefix(last(threadTexts(fs)), "I'm done.")
	}, testutil.Scale(30*time.Second), 50*time.Millisecond, "the run ends in its old thread")

	time.Sleep(5 * restarted.interval)
	got := threadTexts(fs)
	require.Equal(t, []string{ended("One?", "<@UALICE> approved."),
		"I'm waiting for a decision: *review*. A reply here doesn't decide it. I'll pass your message to the next agent that starts.",
		"I'm done. 1 message still waited for an agent."}, got)
	require.Len(t, fs.Sent(func(p fakeslack.Post) bool { return p.Method == "chat.postMessage" && p.Thread == "" }), 1, "one thread per run")
	fs.Mu.Lock()
	defer fs.Mu.Unlock()
	require.Equal(t, map[string]int{"/api/conversations.history": 1, "/api/conversations.replies": 2}, fs.Calls, "a restart reads Slack once per channel, and each thread once before and once after it connects")
}

// TestADiscussionInTheThread asks about a plan in the run's thread and approves the plan
// that comes back. The worker's agent replies "plan 1", then "plan 2".
func TestADiscussionInTheThread(t *testing.T) {
	agent := fakea2a.New(func(i int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: fmt.Sprintf("plan %d", i+1)}}
	})
	t.Cleanup(agent.Close)
	step := ir.Stage{Name: "plan", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: time.Hour, MaxVisits: 5,
		Agent: &ir.AgentStep{Agent: "planner", Message: "Plan.", ContinueFrom: "plan"}, Next: []ir.Transition{{To: "ok"}}}
	gate := ir.Stage{Name: "ok", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour, MaxVisits: 5,
		Approval: &ir.ApprovalStep{Policy: ir.Policy{Users: []string{"alice", "watcher"}}, Title: "${{ steps.plan.output.text }}"},
		Next:     []ir.Transition{{To: ir.End}}}
	b, fs, _ := onInbox(t, &engine.Activities{Kagent: &kagent.Client{BaseURL: agent.URL, HTTP: http.DefaultClient}}, []string{"plan"}, step, gate)
	seen := func(want string) {
		t.Helper()
		require.Eventually(t, func() bool {
			b.pollOnce(t.Context())
			return slices.Contains(threadTexts(fs), want)
		}, testutil.Scale(30*time.Second), 100*time.Millisecond, want)
	}
	seen("plan 1")
	first := fs.Sent(func(p fakeslack.Post) bool { return p.Text == "plan 1" })[0]
	root := first.Thread
	hint := first.Blocks.BlockSet[2].(*slack.ContextBlock).ContextElements.Elements[0].(*slack.TextBlockObject)
	require.Equal(t, "Not ready to decide? Reply here with a question or a change, and I'll go back to *plan*.", hint.Text)

	write(t, b, fs, "C1", root, "UALICE", "why?")
	seen(ended("plan 1", "A message sent this back to the agent."))
	seen("plan 1\n\nplan 2")
	require.Empty(t, fs.Sent(func(p fakeslack.Post) bool { return p.Method == "chat.postEphemeral" }))

	b.HandleInteraction(t.Context(), approveOn(first))
	told := fs.Sent(func(p fakeslack.Post) bool { return p.Method == "chat.postEphemeral" })
	require.Len(t, told, 1)
	require.Contains(t, told[0].Text, "this is already over, or it doesn't exist")
	b.HandleInteraction(t.Context(), approveOn(fs.Sent(func(p fakeslack.Post) bool { return p.Text == "plan 1\n\nplan 2" })[0]))
	seen("I'm done.")
	require.Equal(t, 1, count(threadTexts(fs), ended("plan 1…", "<@UALICE> approved.")))
}

// TestAPersonTalksToTheAgentThatWorks writes to a coder in the run's thread while it works, with
// the engine, the inbox and the bridge.
func TestAPersonTalksToTheAgentThatWorks(t *testing.T) {
	var wrote atomic.Bool
	agent := fakea2a.New(nil)
	t.Cleanup(agent.Close)
	agent.PlanText = func(text string) []fakea2a.Stage {
		if strings.HasPrefix(text, "Fix it.") {
			return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: wrote.Load}, {State: string(kagent.StateCompleted), Text: "I fixed the flaky test."}}
		}
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "I use the old helper now."}}
	}
	b, fs, _ := onInbox(t, &engine.Activities{Kagent: &kagent.Client{BaseURL: agent.URL, HTTP: http.DefaultClient}}, nil,
		ir.Stage{Name: "implement", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: time.Hour, MaxVisits: 1, Description: "Write the fix",
			Agent: &ir.AgentStep{Agent: "coder", Message: "Fix it."}, Report: "${{ steps.implement.output.text }}", Next: []ir.Transition{{To: "ok"}}},
		ir.Stage{Name: "ok", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour, MaxVisits: 1,
			Approval: &ir.ApprovalStep{Policy: ir.Policy{Users: []string{"alice", "watcher"}}, Title: "Merge it?"}, Next: []ir.Transition{{To: ir.End}}})
	poll := func(what string, seen func() bool) {
		t.Helper()
		require.Eventually(t, func() bool { b.pollOnce(t.Context()); return seen() }, testutil.Scale(30*time.Second), 100*time.Millisecond, what)
	}
	poll("the coder works", func() bool { return len(agent.Opens()) == 1 && len(bridgeThreads(fs)) == 1 })
	write(t, b, fs, "C1", bridgeThreads(fs)[0].TS, "UALICE", "use the old helper instead")
	poll("an answer that says when", func() bool { return len(said(fs)) == 1 })
	wrote.Store(true)
	poll("the approval", func() bool { return slices.Contains(said(fs), "Merge it?") })
	b = restart(b)
	b.pollOnce(t.Context())
	b.settleUpdates(t)
	require.Equal(t, []string{
		"use the old helper instead",
		"I'm on *Write the fix*. The agent gets your message when it finishes what it's doing, if there's time.",
		"text {b:Write the fix} answered:\nquote I use the old helper now.\n" +
			"text {b:Write the fix} is done:\nquote I fixed the flaky test.\n\nI use the old helper now.",
		"*Merge it?* [Approve] [Reject]",
	}, visible(fs))
	require.Contains(t, bridgeThreads(fs)[0].Text, "✓ Write the fix · “I fixed the flaky test. I use the old helper now.”")
}

// TestTheThreadCountsToolCalls has an agent that makes two tool calls and fails, and makes none in its
// second attempt, with the engine, the inbox and the bridge. The fake agent's words, tools, arguments and
// results are all secret.
func TestTheThreadCountsToolCalls(t *testing.T) {
	var failed, done atomic.Bool
	agent := fakea2a.New(func(n int) []fakea2a.Stage {
		if n == 0 {
			return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Artifacts: fakea2a.ToolCalls(*clock(9, 0), *clock(9, 30)), Until: failed.Load},
				{State: string(kagent.StateFailed)}}
		}
		return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: done.Load}, {State: string(kagent.StateCompleted), Text: "Fixed."}}
	})
	t.Cleanup(agent.Close)
	b, fs, _ := onInbox(t, &engine.Activities{Kagent: &kagent.Client{BaseURL: agent.URL, HTTP: http.DefaultClient}}, nil,
		ir.Stage{Name: "implement", Kind: ir.KindAgent, MaxAttempts: 2, Timeout: time.Hour, MaxVisits: 1, Description: "Write the fix",
			Agent: &ir.AgentStep{Agent: "coder", Message: "Fix it."}, Next: []ir.Transition{{To: ir.End}}})
	shows := func(what, row string, want bool) {
		t.Helper()
		require.Eventually(t, func() bool {
			b.pollOnce(t.Context())
			b.settleUpdates(t)
			threads := bridgeThreads(fs)
			return len(threads) == 1 && strings.Contains(threads[0].Text, ".\n2 tool calls, the latest <!date^1893576600^{date_short} at {time}|Jan 2 09:30 UTC>.\n\n▸ Write the fix") == want &&
				strings.Contains(threads[0].Text, row+" Write the fix")
		}, testutil.Scale(30*time.Second), 100*time.Millisecond, what)
	}
	shows("the agent works", "▸", true)
	failed.Store(true)
	shows("the step waits to try again", "◷", false)
	require.Contains(t, bridgeThreads(fs)[0].Text, "\nTrying again after a failure: *Write the fix*, <!date^")
	shows("the second attempt works", "▸", false)
	done.Store(true)
	shows("the run ended", "✓", false)
	for _, p := range fs.Sent(func(fakeslack.Post) bool { return true }) {
		require.NotContains(t, p.Text+drawn(p.Blocks.BlockSet), "secret")
	}
	require.NotContains(t, strings.Join(threadTexts(fs), "\n"), "tool call", "no post is about them")
}
