package slackbridge

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
)

const (
	passedOn = "Passed to the run. The next agent step will read it, if there is one."
	keptOut  = "Not passed on, so the decision is still open."
)

// talking is replied for a run that has an agent for its thread.
func talking(t *testing.T) (*stubInbox, *Bridge, *fakeSlack, string) {
	s, b, fs, root := replied(t)
	s.change(func(d *inbox.RunDetail) { d.Agent = "lead" })
	b.pollOnce(t.Context())
	return s, b, fs, root
}

// answer ends turn n with the agent's reply.
func (s *stubInbox) answer(n int, reply string) {
	s.update(func() { s.turns[n-1].State, s.turns[n-1].Reply = engine.TurnDone, reply })
}

// decide puts the stub's run at an approval that is discussed with its planner.
func (s *stubInbox) decide() {
	s.change(func(d *inbox.RunDetail) {
		next := atStage("approve_plan", ir.KindApproval, 1)
		next.Steps[0].DiscussWith, next.Agent, next.Messages, next.Unread = "plan", d.Agent, d.Messages, d.Unread
		*d = next
	})
}

// late passes the time limit of every reply that waits.
func (b *Bridge) late() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, replies := range b.owed {
		for i := range replies {
			replies[i].by = time.Now().Add(-time.Second)
		}
	}
}

// lastPost is the bridge's last post in the run's thread, as Slack has it now.
func lastPost(fs *fakeSlack) post {
	root := bridgeThreads(fs)[0].ts
	posts := fs.sent(func(p post) bool { return p.method == "chat.postMessage" && p.bot == "" && p.thread == root })
	return posts[len(posts)-1]
}

// contextOf is the text of p's last context block.
func contextOf(p post) string {
	for _, block := range slices.Backward(p.blocks.BlockSet) {
		if c, ok := block.(*slack.ContextBlock); ok {
			return c.ContextElements.Elements[0].(*slack.TextBlockObject).Text
		}
	}
	return ""
}

func TestTheRunsAgentAnswersAReply(t *testing.T) {
	s, b, fs, root := talking(t)
	ts := write(t, b, fs, "C1", root, "UALICE", "What's the status?")
	b.pollOnce(t.Context())
	b.statuses.settle(t.Context())
	require.Empty(t, said(fs), "the reply waits for the agent")
	require.Equal(t, []string{answering}, fs.shownStatuses())
	require.Equal(t, map[string]string{"C1/" + ts: "What's the status?"}, s.texts[stubRun], "the run has it all the same")

	s.answer(1, "**Writing** the fix. It started 4 minutes ago.")
	for range 3 {
		b.pollOnce(t.Context())
	}
	require.Equal(t, []string{"Writing the fix. It started 4 minutes ago.\n\n" + passedOn}, said(fs))
	require.Equal(t, passedOn, contextOf(lastPost(fs)))
	require.Equal(t, []string{ts}, answered(fs))
	b.statuses.settle(t.Context())
	require.Equal(t, []string{implementing}, fs.shownStatuses())

	write(t, b, fs, "C1", root, "UALICE", "and then?")
	require.Equal(t, []string{fakeBotUser + " agent: Writing the fix. It started 4 minutes ago."},
		slices.DeleteFunc(brief(s.asked[1].Context), func(m string) bool { return !strings.Contains(m, " agent: ") }),
		"the agent hears its own words, and not the bridge's")
	require.Contains(t, brief(s.asked[1].Context), "alice person: What's the status?")
}

func TestAReplyWithoutAnAnswerFromTheAgent(t *testing.T) {
	const fixed = "I'm on *implement*. " + passedOn
	for name, silent := range map[string]func(*stubInbox, *Bridge){
		"its turn failed": func(s *stubInbox, _ *Bridge) {
			s.update(func() { s.turns[0].State, s.turns[0].ErrorType = engine.TurnFailed, engine.ErrTimedOut })
		},
		"it said nothing": func(s *stubInbox, _ *Bridge) { s.answer(1, " \n") },
		"it is too slow":  func(_ *stubInbox, b *Bridge) { b.late() },
	} {
		t.Run(name, func(t *testing.T) {
			s, b, fs, root := talking(t)
			ts := write(t, b, fs, "C1", root, "UALICE", "What's the status?")
			b.pollOnce(t.Context())
			require.Empty(t, said(fs))
			silent(s, b)
			b.pollOnce(t.Context())
			require.Equal(t, []string{fixed}, said(fs))
			s.answer(1, "Too late.")
			b.pollOnce(t.Context())
			require.Equal(t, []string{fixed}, said(fs), "one answer, never both")
			require.Equal(t, []string{ts}, answered(fs))
		})
	}
	t.Run("nobody can read the answers", func(t *testing.T) {
		_, b, fs, root := talking(t)
		wrapInbox(t, b, func(r *http.Request) int {
			if strings.HasSuffix(r.URL.Path, "/messages") && r.Method == http.MethodGet {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		write(t, b, fs, "C1", root, "UALICE", "What's the status?")
		b.pollOnce(t.Context())
		require.Empty(t, said(fs))
		b.late()
		b.pollOnce(t.Context())
		require.Equal(t, []string{fixed}, said(fs))
	})
}

func TestQuickRepliesToAnAgentGetTheirOwnAnswers(t *testing.T) {
	s, b, fs, root := talking(t)
	var sent []string
	for _, text := range []string{"one", "two", "three"} {
		sent = append(sent, write(t, b, fs, "C1", root, "UALICE", text))
	}
	s.answer(1, "First.")
	b.pollOnce(t.Context())
	s.answer(3, "Third.")
	s.answer(2, "Second.")
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Equal(t, []string{"First.\n\n" + passedOn, "Second.\n\n" + passedOn, "Third.\n\n" + passedOn}, said(fs))
	require.Equal(t, sent, answered(fs))
}

func TestARunEndsWhileItsAgentThinks(t *testing.T) {
	s, b, fs, root := talking(t)
	ts := write(t, b, fs, "C1", root, "UALICE", "use the helper")
	b.pollOnce(t.Context())
	s.close(completed)
	s.answer(1, "Too late.")
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Len(t, said(fs), 1)
	require.Contains(t, said(fs)[0], "That was my last step, so I'm done.")
	require.NotContains(t, said(fs)[0], "Too late.")
	require.Equal(t, []string{ts}, answered(fs))
}

func TestABridgeRestartsWhileTheAgentThinks(t *testing.T) {
	s, old, fs, root := talking(t)
	write(t, old, fs, "C1", root, "UALICE", "one")
	s.answer(1, "First.")
	old.pollOnce(t.Context())
	ts := write(t, old, fs, "C1", root, "UALICE", "two")

	b := restart(old)
	b.pollOnce(t.Context())
	require.Len(t, s.asked, 2, "the same message is the same turn")
	require.Len(t, s.texts[stubRun], 2)
	s.answer(2, "Second.")
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Equal(t, []string{"First.\n\n" + passedOn, "Second.\n\n" + passedOn}, said(fs))
	require.Equal(t, ts, last(answered(fs)))
}

func TestALongAnswerIsOnePost(t *testing.T) {
	s, b, fs, root := talking(t)
	write(t, b, fs, "C1", root, "UALICE", "tell me everything")
	s.answer(1, strings.Repeat(strings.Repeat("word ", 100)+"\n\n", 20))
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Len(t, said(fs), 1)
	require.Equal(t, wordsCut+" "+passedOn, contextOf(lastPost(fs)))
}

// held is a reply at an approval that the run's agent answered, and the post with its button.
func held(t *testing.T) (s *stubInbox, b *Bridge, fs *fakeSlack, ts string, p post) {
	s, b, fs, root := talking(t)
	s.decide()
	b.pollOnce(t.Context())
	ts = write(t, b, fs, "C1", root, "UALICE", "is it safe?")
	s.answer(1, "I can't see the plan itself.")
	b.pollOnce(t.Context())
	require.Empty(t, s.texts[stubRun], "the run didn't get it")
	require.Equal(t, []string{"I can't see the plan itself.\n\n" + keptOut}, said(fs))
	p = lastPost(fs)
	require.Equal(t, "Ask for changes with this", stopOn(p).Text.Text)
	return s, b, fs, ts, p
}

func TestAskingForChanges(t *testing.T) {
	s, b, fs, ts, p := held(t)
	clickStop(t, b, p, "UBOB")
	require.Equal(t, "Only <@UALICE> can pass that message on. Reply with your own.", toldTo(fs, "UBOB")[0].text)
	require.Empty(t, s.texts[stubRun])

	// Alice edits her message before she presses the button.
	fs.mu.Lock()
	fs.posts[slices.IndexFunc(fs.posts, func(p post) bool { return p.ts == ts })].text = "is it safe? Add a test."
	fs.mu.Unlock()
	for range 2 {
		clickStop(t, b, p, "UALICE")
	}
	require.Equal(t, map[string]string{"C1/" + ts: "is it safe? Add a test."}, s.texts[stubRun], "once, and as it reads now")
	require.Equal(t, 1, s.details[stubRun].Messages)
	now := lastPost(fs)
	require.Equal(t, "I can't see the plan itself.\n\nPassed to the run.", now.text)
	require.Nil(t, stopOn(now))
	require.Equal(t, "Passed to the run.", contextOf(now))
	restart(b).pollOnce(t.Context())
	require.Equal(t, []string{ts}, answered(fs), "the changed post still answers the reply")
}

func TestTheButtonOfADeletedMessage(t *testing.T) {
	s, b, fs, ts, p := held(t)
	fs.remove(ts)
	clickStop(t, b, p, "UALICE")
	require.Equal(t, 1, toldAlice(fs, "That message is gone, so I didn't pass it on."))
	require.Empty(t, s.texts[stubRun])
}

func TestTheButtonAfterTheRunEnded(t *testing.T) {
	s, b, fs, _, p := held(t)
	s.close(completed)
	clickStop(t, b, p, "UALICE")
	require.Equal(t, 1, toldAlice(fs, noMore))
	require.NotNil(t, stopOn(lastPost(fs)))
}

func TestAHeldReplyWithoutAnAnswer(t *testing.T) {
	s, b, fs, root := talking(t)
	s.decide()
	write(t, b, fs, "C1", root, "UALICE", "is it safe?")
	b.late()
	b.pollOnce(t.Context())
	require.Equal(t, []string{"I'm waiting for a decision: *approve_plan*.\n\n" + keptOut}, said(fs))
	require.NotNil(t, stopOn(lastPost(fs)))

	write(t, b, fs, "C1", root, "UALICE", "hello?")
	s.answer(2, "I'm here.")
	s.change(func(d *inbox.RunDetail) { *d = atWork("implement", 1); d.Agent = "lead" })
	b.pollOnce(t.Context())
	require.Equal(t, "I'm here.\n\nNot passed on.", last(said(fs)))
	require.Equal(t, "Pass it on", stopOn(lastPost(fs)).Text.Text)

	write(t, b, fs, "C1", root, "UALICE", "bye")
	s.close(completed)
	b.pollOnce(t.Context())
	require.NotContains(t, last(said(fs)), "Passed to the run")
}

func TestRunAnswersAreCounted(t *testing.T) {
	s, b, fs, root := talking(t)
	before := func(outcome string) float64 {
		return metricstest.Value(t, "kw_slack_run_answers_total", map[string]string{"outcome": outcome})
	}
	done, fixed := before("answered"), before("fixed")
	write(t, b, fs, "C1", root, "UALICE", "one")
	write(t, b, fs, "C1", root, "UALICE", "two")
	s.answer(1, "First.")
	b.late()
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Equal(t, []float64{done + 1, fixed + 1}, []float64{before("answered"), before("fixed")})
}

// The poll that posts the answer is a trace of its own.
func TestAnAnswerIsInTheTraceOfItsReply(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(tp) })
	s, b, fs, root := talking(t)
	write(t, b, fs, "C1", root, "UALICE", "one")
	s.answer(1, "First.")
	b.pollOnce(t.Context())

	byID, byName := map[trace.SpanID]sdktrace.ReadOnlySpan{}, map[string]sdktrace.ReadOnlySpan{}
	for _, span := range rec.Ended() {
		byID[span.SpanContext().SpanID()], byName[span.Name()] = span, span
	}
	post := byName["slack post"]
	require.Contains(t, post.Attributes(), attribute.String("slack.post", heardKey+answered(fs)[0]))
	reply := byID[post.Parent().SpanID()]
	require.Equal(t, "slack reply", reply.Name())
	require.Contains(t, reply.Attributes(), attribute.Int("kworkflow.turn", 1))
	require.Equal(t, "slack event", byID[reply.Parent().SpanID()].Name())
	require.NotContains(t, fmt.Sprint(reply.Attributes()), "First.")
}

func TestAnAnswerAfterAStop(t *testing.T) {
	s, b, fs, root := talking(t)
	write(t, b, fs, "C1", root, "UALICE", "wait, one more thing")
	write(t, b, fs, "C1", root, "UALICE", "stop")
	clickStop(t, b, toldTo(fs, "UALICE")[0], "UALICE")
	s.answer(1, "I'm listening.")
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Contains(t, said(fs), "I'm listening.\n\nPassed to the run, but it starts no more agent steps to read it.")
}
