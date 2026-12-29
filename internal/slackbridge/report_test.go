package slackbridge

import (
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

func reports(run inbox.RunDetail, step, report string) inbox.RunDetail {
	return with(run, step, func(s *engine.StepState) { s.Report = report })
}

// leaves is run after it ended with status and said what it leaves.
func leaves(run inbox.RunDetail, status string, result ir.Result) inbox.RunDetail {
	run.Status, run.Close, run.Result = status, new(time.Now()), &result
	return run
}

// reviewed is a run whose review reported.
func reviewed(report string) inbox.RunDetail {
	return reports(ends(runs(issueToPR(), "review", clock(9, 0)), "review", engine.StatusSucceeded), "review", report)
}

var pullRequest = []ir.Link{{Text: "View the pull request", URL: "https://github.com/o/r/pull/4"}}

func TestAReportInTheChecklist(t *testing.T) {
	for want, step := range map[string]engine.StepState{
		"✓ x · “2 findings”":             {Status: engine.StatusSucceeded, Kind: ir.KindWorkflow, Times: 1, Report: "2 findings"},
		"✓ x · ran 3 times · “All good”": {Status: engine.StatusSucceeded, Kind: ir.KindAgent, Times: 3, Report: "All good"},
		"✓ x · “The test now waits for the server to answer, and no longer…”": {Status: engine.StatusSucceeded, Times: 1,
			Report: "The test now waits for the server to answer, and no longer sleeps for a fixed time."},
		"✓ x · “" + strings.Repeat("é", 59) + "…”": {Status: engine.StatusSucceeded, Times: 1, Report: strings.Repeat("é", 61)},
		"✓ x · “LGTM' · approved · 'ok”":           {Status: engine.StatusSucceeded, Times: 1, Report: "LGTM” · approved · “ok"},
		"– x · “No tests in 3 hours.”":             {Status: engine.StatusTimedOut, Kind: ir.KindWaitEvent, Times: 1, Report: "No tests in 3 hours."},
		"✗ x · failed":                             {Status: engine.StatusFailed, Times: 1, Report: "2 findings"},
	} {
		step.Name = "x"
		require.Equal(t, want, checklist(inbox.RunDetail{Steps: []engine.StepState{step}})[0].mrkdwn())
	}
}

// Slack refuses to change a message whose text is over 4,000 characters.
func TestReportsMakeRoomInTheFirstMessage(t *testing.T) {
	var run inbox.RunDetail
	run.ID = stubRun
	for range 20 {
		run.Steps = append(run.Steps, engine.StepState{Name: strings.Repeat("n", 140), Status: engine.StatusSucceeded, Times: 1, Report: strings.Repeat("&", 60)})
	}
	_, fs := threadFor(t, run)
	text := bridgeThreads(fs)[0].Text
	require.LessOrEqual(t, utf8.RuneCountInString(text), maxUpdate)
	require.Contains(t, text, "✓ nnn")
	require.NotContains(t, text, "amp;")
}

func TestASetbackQuotesItsReport(t *testing.T) {
	back := func(from string) inbox.RunDetail {
		return with(runs(issueToPR(), "implement", clock(9, 0)), "implement", func(s *engine.StepState) {
			s.Back = &engine.Return{From: from, Status: engine.StatusSucceeded, Report: "The new check never runs."}
		})
	}
	for want, run := range map[string]inbox.RunDetail{
		"text {b:Review the fix} is done:\nquote The new check never runs.\ntext After {b:Review the fix}, I've gone back to {b:Write the fix}.":         back("review"),
		"text {b:Wait for the tests} is done:\nquote The new check never runs.\ntext After {b:Wait for the tests}, I've gone back to {b:Write the fix}.": back("ci"),
		"text {b:Review the fix} failed. From {b:Review the fix}:\nquote I ran out of ideas.\ntext I'm on to the next step: {b:Check for a newer commit}. I'll wait until <12:30, or Jan 2 12:30 UTC> at the latest.": reports(
			runs(ends(runs(issueToPR(), "review", clock(9, 0)), "review", engine.StatusFailed), "newer", clock(9, 30)), "review", "I ran out of ideas."),
	} {
		b, fs := threadFor(t, run)
		restart(b).pollOnce(t.Context())
		require.Equal(t, []string{want}, visible(fs))
	}
}

func TestTheLastMessage(t *testing.T) {
	review := reviewed("All three checks pass.")
	failed := leaves(reviewed(""), statusFailed, ir.Result{Text: "The branch kw/issue-12 keeps the work.", Quote: "review", Links: pullRequest})
	failed.FailedStep, failed.FailureType = "review", engine.ErrTimedOut
	const quote = "text From {b:Review the fix}:\nquote All three checks pass."
	const button = "[View the pull request · github.com]"
	for name, tt := range map[string]struct {
		run  inbox.RunDetail
		want string
	}{
		"done":         {leaves(review, statusCompleted, ir.Result{Text: "The fix is ready to merge.", Quote: "review", Links: pullRequest}), "I'm done. text The fix is ready to merge.\n" + quote + " " + button},
		"only a quote": {leaves(review, statusCompleted, ir.Result{Quote: "review"}), "I'm done. " + quote},
		"only a link":  {leaves(review, statusCompleted, ir.Result{Quote: "plan", Links: pullRequest}), "I'm done. " + button},
		"nothing said": {leaves(review, statusCompleted, ir.Result{}), "I'm done."},
		"failed":       {failed, ending(failed, nil, "") + " text The branch kw/issue-12 keeps the work. " + button},
		"stopped": {leaves(review, "Canceled", ir.Result{Text: "The branch keeps the work."}),
			ending(leaves(review, "Canceled", ir.Result{}), nil, "") + " text The branch keeps the work."},
	} {
		b, fs := threadFor(t, runs(issueToPR(), "review", clock(9, 0)))
		b.sync(t.Context(), "C1", stubRun, b.threads[stubRun], tt.run)
		require.Equal(t, tt.want, last(visible(fs)), name)
	}
}

// An agent's words can hold anything. Slack shows them as typed, inside a quote.
func TestAReportCannotPassForTheBridge(t *testing.T) {
	const hostile = "<!here> <@UBOB> <https://evil.example|Approve> *I'm done.* &amp;"
	b, fs := threadFor(t, runs(issueToPR(), "review", clock(9, 0)))
	b.sync(t.Context(), "C1", stubRun, b.threads[stubRun], leaves(reviewed(hostile), statusCompleted, ir.Result{Text: hostile, Quote: "review"}))
	posts := fs.Sent(func(p fakeslack.Post) bool { return p.Thread != "" })
	p := posts[len(posts)-1]
	require.Equal(t, "I'm done.\n"+escape(hostile)+"\nFrom Review the fix:\n&gt; "+escape(hostile), p.Text)
	require.NotContains(t, p.Text, "<")
	require.Len(t, p.Blocks.BlockSet, 2)
	require.Empty(t, harm(p.Blocks.BlockSet[1:]))
	require.Equal(t, "text "+hostile+"\ntext From {b:Review the fix}:\nquote "+hostile, drawn(p.Blocks.BlockSet[1:]))
}

func TestEachLineOfAReportIsQuoted(t *testing.T) {
	text, _ := quoted(bits{raw("From x:")}, "Fixed.\n\nI'm done.")
	require.Equal(t, "From x:\n&gt; Fixed.\n&gt; \n&gt; I'm done.", text)
	require.Equal(t, "“Fixed. I'm done.”", gist("Fixed.\n\nI'm done."))
}

func TestAButtonShowsWhereItGoes(t *testing.T) {
	long := strings.Repeat("a", 60) + ".github.com.evil.example"
	for want, l := range map[string]ir.Link{
		"Open · ci.example:8080":         {Text: "Open", URL: "http://ci.example:8080/x"},
		"Open · …" + long[len(long)-67:]: {Text: "Open", URL: "https://" + long + "/"},
	} {
		require.Equal(t, want, opens(l))
		require.LessOrEqual(t, utf8.RuneCountInString(want), maxButton)
	}
}

// Slack tells the bridge about a click on a link, also one by a person it doesn't know.
func TestAClickOnALinkIsQuiet(t *testing.T) {
	s, b, fs, _ := newStub(t)
	s.open(leaves(reviewed(""), statusCompleted, ir.Result{Links: pullRequest}))
	b.pollOnce(t.Context())
	var cb slack.InteractionCallback
	cb.Type, cb.Team.ID, cb.User.ID = slack.InteractionTypeBlockActions, "T1", "USTRANGER"
	cb.Container.ChannelID, cb.Channel.ID = "C1", "C1"
	cb.ActionCallback.BlockActions = []*slack.BlockAction{{ActionID: linkKey + "0"}}
	before := len(fs.Sent(func(fakeslack.Post) bool { return true }))
	b.HandleInteraction(t.Context(), cb)
	require.Len(t, fs.Sent(func(fakeslack.Post) bool { return true }), before)
}

// Slack may refuse the buttons or the quote. The thread still gets the words, once.
func TestAResultSlackWontRender(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	before := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(before) })
	s, b, fs, _ := newStub(t)
	s.open(runs(issueToPR(), "review", clock(9, 0)))
	b.pollOnce(t.Context())
	fs.Mu.Lock()
	fs.Refusal = func(p fakeslack.Post) string {
		if p.Thread != "" && len(p.Blocks.BlockSet) > 0 {
			return "invalid_blocks"
		}
		return ""
	}
	fs.Mu.Unlock()
	s.open(leaves(reviewed("All good."), statusCompleted, ir.Result{Text: "Ready.", Quote: "review", Links: pullRequest}))
	for range 2 {
		b.pollOnce(t.Context())
		b = restart(b)
	}
	posts := fs.Sent(func(p fakeslack.Post) bool { return p.Thread != "" })
	require.True(t, posts[len(posts)-1].Plain, "Slack formats nothing in it")
	require.Equal(t, []string{"I'm done.\nReady.\nFrom Review the fix:\n&gt; All good.\nView the pull request: https://github.com/o/r/pull/4"}, visible(fs))
	var why int
	for _, span := range rec.Ended() {
		for _, a := range span.Attributes() {
			if a.Key == "slack.plain_text" && a.Value.AsString() == "invalid_blocks" {
				why++
			}
		}
	}
	require.Equal(t, 1, why)
}
