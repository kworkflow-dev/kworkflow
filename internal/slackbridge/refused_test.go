package slackbridge

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
)

// refuseWith answers each call that keep picks with code, and returns how many it refused.
func (f *fakeSlack) refuseWith(code string, keep func(fakeslack.Post) bool) *int {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	n := 0
	f.Refusal = func(p fakeslack.Post) string {
		if keep == nil || !keep(p) {
			return ""
		}
		n++
		return code
	}
	return &n
}

func hasBlocks(p fakeslack.Post) bool { return len(p.Blocks.BlockSet) > 0 }

// Slack refuses every block that the bridge sends, and the bridge is up or restarts at each step.
func TestARunWhoseBlocksSlackRefuses(t *testing.T) {
	for _, code := range []string{"invalid_blocks", "invalid_blocks_format", "msg_blocks_too_long", "invalid_arguments"} {
		for _, restarts := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, restarts=%t", code, restarts), func(t *testing.T) {
				s, b, fs, logs := newStub(t)
				refused := fs.refuseWith(code, hasBlocks)
				before := metricstest.Value(t, "kw_slack_calls_total", map[string]string{"outcome": "refused", "error": code})
				step := func(run inbox.RunDetail) {
					s.open(run)
					for range 2 {
						b.pollOnce(t.Context())
						b.settleUpdates(t)
						if restarts {
							b = restart(b)
						}
					}
				}
				asking := runs(issueToPR(), "approve_plan", clock(9, 0))
				asking.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall *I* <go> ahead?")}
				step(asking)
				first := bridgeThreads(fs)
				require.Len(t, first, 1)
				require.True(t, first[0].Plain, "Slack formats nothing in it")
				require.Contains(t, first[0].Text, "issue #12")
				require.Contains(t, first[0].Text, "\nWaiting for a decision: Approve the plan, until Jan 2 12:00 UTC. Answer here: https://team.slack.com/")
				require.Contains(t, first[0].Text, "To stop this run, write stop in this thread.")
				require.NotContains(t, first[0].Text, "<!date")
				require.Equal(t, []string{"Shall *I* &lt;go&gt; ahead?\nAnswer this in the inbox."}, visible(fs))
				for _, p := range fs.Sent(func(p fakeslack.Post) bool { return p.Thread != "" }) {
					require.True(t, p.Plain, "Slack formats nothing in %q", p.Text)
				}
				require.Equal(t, 1, strings.Count(logs.String(), "key=task/"), "one refusal of the task: %s", logs)

				going := runs(issueToPR(), "implement", clock(9, 5))
				going.Decisions = []engine.TaskDecision{{Task: gateTask(1), Step: "approve_plan", Outcome: engine.OutcomeApproved}}
				step(going)
				require.Len(t, bridgeThreads(fs), 1)
				require.Contains(t, bridgeThreads(fs)[0].Text, "\nNow: Write the fix, since ")
				require.Equal(t, []string{ended("Shall *I* &lt;go&gt; ahead?", "Approved in the inbox.")}, visible(fs))

				require.InDelta(t, *refused, metricstest.Value(t, "kw_slack_calls_total", map[string]string{"outcome": "refused", "error": code})-before, 0)
				seen := *refused
				step(going)
				require.Equal(t, seen, *refused, "nothing goes out again")
			})
		}
	}
}

// Slack takes the first message and then refuses the blocks of a change to it.
func TestARefusedChangeOfTheFirstMessage(t *testing.T) {
	b, fs := threadFor(t, runs(issueToPR(), "plan", clock(9, 0)))
	require.NotNil(t, stopOn(bridgeThreads(fs)[0]))
	refused := fs.refuseWith("invalid_blocks", hasBlocks)
	b.sync(t.Context(), "C1", stubRun, b.threads[stubRun], runs(issueToPR(), "implement", clock(9, 5)))
	b.settleUpdates(t)
	first := bridgeThreads(fs)[0]
	require.Contains(t, first.Text, "\nNow: Write the fix, since ")
	require.Empty(t, first.Blocks.BlockSet)
	require.Equal(t, 1, *refused)
}

// Slack takes a task and refuses the blocks that replace its buttons.
func TestATaskWhoseNoteSlackRefuses(t *testing.T) {
	s, b, fs, _ := newStub(t)
	s.open(atStage("review", ir.KindAgent, 1, approval("task/1", "One?")))
	b.pollOnce(t.Context())
	fs.refuseWith("invalid_blocks", hasBlocks)
	clickApprove(t, b, fs, "One?")
	require.Equal(t, []string{ended("One?", "<@UALICE> approved.")}, visible(fs))
	for _, p := range fs.Sent(func(p fakeslack.Post) bool { return p.Method == "chat.update" }) {
		require.True(t, p.Plain, "Slack formats nothing in %q", p.Text)
	}
}

// Slack refuses only a task's buttons, and returns the text with blocks of its own making. The task
// ends after a restart.
func TestARefusedTaskEndsAfterARestart(t *testing.T) {
	s, b, fs, _ := newStub(t)
	fs.refuseWith("invalid_blocks", func(p fakeslack.Post) bool { return p.Thread != "" && hasBlocks(p) })
	s.open(atStage("review", ir.KindAgent, 1, approval("task/1", "One?")))
	b.pollOnce(t.Context())
	fs.refuseWith("", nil)
	fs.Shows = func(m map[string]any) {
		if m["blocks"] == nil {
			m["blocks"] = []slack.Block{slack.NewRichTextBlock("", slack.NewRichTextSection(bits{raw(fmt.Sprint(m["text"]))}.elements()...))}
		}
	}
	d := atStage("ship", ir.KindAgent, 1)
	d.Decisions = []engine.TaskDecision{{Task: "task/1", Step: "review", Outcome: engine.OutcomeRejected}}
	s.open(d)
	restart(b).pollOnce(t.Context())
	require.Equal(t, []string{"*One?* Rejected in the inbox."}, visible(fs))
}

// Text doesn't help against these, and after some of them Slack may have stored the post.
func TestOtherRefusalsKeepTheBlocks(t *testing.T) {
	for _, code := range []string{"is_archived", "missing_scope", "not_in_channel", "channel_not_found", "restricted_action", "metadata_too_large", "ratelimited", "internal_error", "fatal_error", "service_unavailable"} {
		t.Run(code, func(t *testing.T) {
			s, b, fs, _ := newStub(t)
			tries := fs.refuseWith(code, func(p fakeslack.Post) bool { return p.Method == "chat.postMessage" })
			s.open(running("review", approval("task/1", "One?")))
			b.pollOnce(t.Context())
			require.Equal(t, 1, *tries)
			require.Empty(t, bridgeThreads(fs))
			fs.refuseWith("", nil)
			b.pollOnce(t.Context())
			require.NotNil(t, stopOn(bridgeThreads(fs)[0]))
			require.Equal(t, []string{"*One?* [Approve] [Reject]"}, visible(fs))

			tries = fs.refuseWith(code, func(p fakeslack.Post) bool { return p.Method == "chat.update" })
			b.sync(t.Context(), "C1", stubRun, b.threads[stubRun], running("ship", approval("task/1", "One?")))
			b.updates.settle(t.Context())
			require.Equal(t, 1, *tries)
			require.NotNil(t, stopOn(bridgeThreads(fs)[0]))
		})
	}
}

// Slack says where in the blocks the fault is, and may quote what is there.
func TestARefusalIsLoggedWithoutItsText(t *testing.T) {
	s, b, fs, logs := newStub(t)
	next := http.DefaultTransport
	refuse := true
	b.slack = slack.New("xoxb-test", slack.OptionAPIURL(fs.URL+"/api/"), slack.OptionHTTPClient(&http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/api/chat.postMessage" && refuse {
			refuse = false
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"ok":false,"error":"invalid_blocks","errors":["unsupported type: hunter2 [json-pointer:/0/type]"],
				"response_metadata":{"messages":["[ERROR] unsupported type: hunter2 [json-pointer:/0/type]","[ERROR] must be more than 0 characters [json-pointer:/1/elements/0/text/text]"]}}`))}, nil
		}
		return next.RoundTrip(r)
	})}))
	s.open(running("review"))
	b.pollOnce(t.Context())
	require.Len(t, bridgeThreads(fs), 1)
	require.Contains(t, logs.String(), "run="+stubRun)
	require.Contains(t, logs.String(), "invalid_blocks at /0/type, /1/elements/0/text/text")
	require.NotContains(t, logs.String(), "hunter2")
}

// The card is nothing without its buttons, so the person gets a command that does the same.
func TestACardSlackWontRender(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	refused := fs.refuseWith("invalid_blocks", hasBlocks)
	root := write(t, b, fs, "C1", "", "UALICE", bot+"can you fix issue 78?")
	require.Equal(t, askNoButtons+"`/kw start team-a/fix {\"issue\":78,\"repo\":\"a/b\"}`", lastTold(t, fs, "UALICE"))
	require.Empty(t, textsIn(fs, root))
	require.Equal(t, 1, *refused)
	require.Empty(t, runs.began())
}

// Slack takes a card and refuses the blocks that take its place.
func TestASettledCardSlackWontRender(t *testing.T) {
	_, _, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", bot+"can you fix issue 78?")
	card := cards(fs)[0]
	fs.refuseWith("invalid_blocks", hasBlocks)
	press(t, b, fs, card, "UALICE", cancelAction)
	require.Empty(t, cards(fs))
	require.Equal(t, []string{"<@UALICE> cancelled this."}, textsIn(fs, root))
}
