package slackbridge

import (
	"bytes"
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
	"sync/atomic"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	authorizationv1 "k8s.io/api/authorization/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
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
	tc := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")))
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
		Impersonation: inbox.Impersonators{Kube: grant([]string{"alice", "bob", "watcher"}, []string{"reviewers"})},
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
	bridge := New(slack.New("xoxb-test", slack.OptionAPIURL(slackFake.server.URL+"/api/")),
		&Inbox{URL: inboxServer.URL, TokenFile: tokenFile, HTTP: inboxServer.Client()}, config, 100*time.Millisecond, slog.New(slog.DiscardHandler))
	go func() { done <- bridge.Run(ctx, slackFake.client()) }()
	t.Cleanup(func() {
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
	require.Eventually(t, slackFake.connected, testutil.Scale(10*time.Second), 10*time.Millisecond)
	eventually := func(what string, cond func(c *assert.CollectT)) {
		t.Helper()
		require.EventuallyWithT(t, cond, testutil.Scale(30*time.Second), 50*time.Millisecond, what)
	}

	commandIn := func(teamID, user, text, trigger string) string {
		before := len(slackFake.commandReplies())
		id := slackFake.send("slash_commands", map[string]any{"command": "/kw", "text": text, "team_id": teamID, "user_id": user,
			"channel_id": "CREVIEW", "response_url": slackFake.server.URL + "/response", "trigger_id": trigger})
		var reply string
		eventually("a reply to "+text, func(c *assert.CollectT) {
			assert.True(c, slackFake.acked(id), "acknowledged")
			replies := slackFake.commandReplies()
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
			parents := slackFake.sent(func(p post) bool { return p.thread == "" && strings.Contains(p.text, run) })
			if assert.Len(c, parents, 1) {
				ts = parents[0].ts
				assert.Equal(c, "CREVIEW", parents[0].channel)
			}
		})
		return ts
	}
	inThread := func(ts, method string) []post {
		return slackFake.sent(func(p post) bool { return p.thread == ts && p.method == method })
	}
	texts := func(ts string) []string {
		var out []string
		for _, p := range inThread(ts, "chat.postMessage") {
			out = append(out, p.text)
		}
		return out
	}
	// task waits for the task titled title in the thread at ts, and returns its buttons.
	task := func(ts, title string) []*slack.ButtonBlockElement {
		var buttons []*slack.ButtonBlockElement
		eventually("task "+title, func(c *assert.CollectT) {
			for _, p := range inThread(ts, "chat.postMessage") {
				if p.text == title && len(p.blocks.BlockSet) == 2 {
					for _, e := range p.blocks.BlockSet[1].(*slack.ActionBlock).Elements.ElementSet {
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
		id := slackFake.send("interactive", map[string]any{"type": "block_actions", "team": map[string]string{"id": team},
			"user": map[string]string{"id": user, "team_id": userTeam}, "container": map[string]string{"channel_id": "CREVIEW", "thread_ts": ts},
			"actions": []map[string]string{{"type": "button", "block_id": "task", "action_id": button.ActionID, "value": button.Value}}})
		eventually("acknowledged", func(c *assert.CollectT) { assert.True(c, slackFake.acked(id)) })
	}
	sentMessages := 0
	reply := func(teamID, user, ts, text, subtype string) string {
		sentMessages++
		msgTS := fmt.Sprintf("1700000001.%06d", sentMessages)
		slackFake.send("events_api", map[string]any{"type": "event_callback", "team_id": teamID, "event": map[string]any{
			"type": "message", "subtype": subtype, "channel": "CREVIEW", "user": user, "text": text, "ts": msgTS, "thread_ts": ts}})
		return msgTS
	}
	// toldOnly waits for a message in the thread at ts that only user sees, containing want.
	toldOnly := func(ts, user, want string) {
		eventually(user+" is told "+want, func(c *assert.CollectT) {
			told := slackFake.sent(func(p post) bool {
				return p.method == "chat.postEphemeral" && p.thread == ts && p.user == user && strings.Contains(p.text, want)
			})
			assert.Len(c, told, 1)
		})
	}

	first, second := start("one"), start("two")
	require.NotEqual(t, first, second)
	require.Equal(t, first, start("one"), "a retry with the same trigger ID starts no second run")
	firstTS, secondTS := thread(first), thread(second)

	for _, ts := range []string{firstTS, secondTS} {
		eventually("stage review", func(c *assert.CollectT) { assert.Contains(c, texts(ts), "Stage *review*, visit 1.") })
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
	require.Contains(t, command(eve, "runs"), "isn't mapped")
	// Only the workspace's own users can run a command, so team_id is the user's workspace.
	require.Contains(t, commandIn("T9", alice, "runs", "runs-T9"), "isn't mapped")
	require.Contains(t, command(alice, "start team-a/"+name+"/runs"), "Usage")
	require.Contains(t, command(alice, "start ../runs"), "Usage")

	for _, r := range [][2]string{{"please check &lt;the tests&gt;", ""}, {"to the channel too", "thread_broadcast"}, {"with a file", "file_share"}} {
		msgTS := reply(team, alice, firstTS, r[0], r[1])
		eventually("a reaction", func(c *assert.CollectT) {
			reacted := slackFake.sent(func(p post) bool { return p.method == "reactions.add" && p.ts == msgTS })
			assert.Len(c, reacted, 1)
		})
	}
	require.Equal(t, []engine.Message{
		{From: "alice", Via: bridgeUser, Text: "please check <the tests>"},
		{From: "alice", Via: bridgeUser, Text: "to the channel too"},
		{From: "alice", Via: bridgeUser, Text: "with a file"},
	}, messages(t, tc, first))
	reply(team, alice, firstTS, "", "file_share")
	toldOnly(firstTS, alice, "only text")

	reply(team, eve, secondTS, "let me in", "")
	toldOnly(secondTS, eve, "isn't mapped")
	// Alice's user ID, but in another workspace.
	reply("T9", alice, secondTS, "let me in", "")
	toldOnly(secondTS, alice, "isn't mapped")
	require.Empty(t, messages(t, tc, second))

	approve := task(firstTS, "Review one?")[0]
	click(team, eve, firstTS, approve)
	toldOnly(firstTS, eve, "isn't mapped")
	click(team, bob, firstTS, approve)
	toldOnly(firstTS, bob, "The inbox didn't take your answer")
	click(team, mallory, firstTS, approve)
	toldOnly(firstTS, mallory, "not allowed to impersonate mallory")
	// Alice's user ID, but in another workspace, through Slack Connect.
	click("T9", alice, firstTS, approve)
	toldOnly(firstTS, alice, "isn't mapped")
	require.NotContains(t, strings.Join(texts(firstTS), "\n"), "approved")

	// The container names the other run's thread, but the answer goes to the task's own.
	click(team, alice, secondTS, approve)
	eventually("the answer and the next stage", func(c *assert.CollectT) {
		got := texts(firstTS)
		assert.Contains(c, got, "<@UALICE> approved.")
		assert.Contains(c, got, "Stage *ship*, visit 1.")
	})
	task(firstTS, "Ship &lt;!channel&gt;?")
	click(team, alice, firstTS, approve)
	toldOnly(firstTS, alice, "already decided")
	// The second run still waits on its own review.
	require.NotContains(t, texts(secondTS), "Stage *ship*, visit 1.")

	click(team, alice, secondTS, task(secondTS, "Review two?")[1])
	eventually("the end of the run", func(c *assert.CollectT) { assert.Contains(c, texts(secondTS), "Run failed at step *review*.") })

	time.Sleep(10 * bridge.interval)
	for _, ts := range []string{firstTS, secondTS} {
		got := texts(ts)
		seen := map[string]int{}
		for _, text := range got {
			seen[text]++
		}
		for text, n := range seen {
			require.Equal(t, 1, n, "%q in %v", text, got)
		}
	}
	require.Len(t, slackFake.sent(func(p post) bool { return p.thread == "" && p.method == "chat.postMessage" }), 2, "one thread per run")
	require.ElementsMatch(t, []string{"Stage *review*, visit 1.", "Review two?", "<@UALICE> rejected.", "Run failed at step *review*."}, texts(secondTS))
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

// TestPollForgetsClosedRuns drops a closed run's thread once the inbox stops listing it, and
// keeps it while the list is cut short, because the run may be past the end of the page.
func TestPollForgetsClosedRuns(t *testing.T) {
	const run = "run/team-a/w/1"
	var list atomic.Value
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/runs", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(list.Load().(string))) })
	mux.HandleFunc("GET /v1/runs/team-a/w/1", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"id": run, "status": "COMPLETED", "start": "2999-01-01T00:00:00Z", "close": "2999-01-01T00:01:00Z"})
	})
	inboxServer := httptest.NewServer(mux)
	t.Cleanup(inboxServer.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("bridge-token"), 0o600))
	slackFake := newFakeSlack(t)
	var logs bytes.Buffer
	bridge := New(slack.New("xoxb-test", slack.OptionAPIURL(slackFake.server.URL+"/api/")),
		&Inbox{URL: inboxServer.URL, TokenFile: tokenFile, HTTP: inboxServer.Client()},
		Config{Channels: []Channel{{Namespace: "team-a", Channel: "C1", Reader: Person{User: "watcher"}}}},
		time.Second, slog.New(slog.NewTextHandler(&logs, nil)))
	tracked := func() (int, int) {
		bridge.mu.Lock()
		defer bridge.mu.Unlock()
		return len(bridge.threads), len(bridge.runs)
	}

	list.Store(`{"runs":[{"id":"` + run + `","status":"COMPLETED","start":"2999-01-01 00:00:00Z"}],"truncated":true}`)
	bridge.pollOnce(t.Context())
	require.Len(t, slackFake.sent(func(p post) bool { return p.text == "Run completed." }), 1)
	require.Contains(t, logs.String(), "listed only some runs")

	list.Store(`{"runs":[],"truncated":true}`)
	bridge.pollOnce(t.Context())
	threads, runs := tracked()
	require.Equal(t, [2]int{1, 1}, [2]int{threads, runs}, "a cut-short list forgets nothing")

	list.Store(`{"runs":[],"truncated":false}`)
	bridge.pollOnce(t.Context())
	threads, runs = tracked()
	require.Equal(t, [2]int{0, 0}, [2]int{threads, runs})
}
