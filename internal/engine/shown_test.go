package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// showEnv is a run's environment with a chat thread, and what it logs.
func showEnv(t *testing.T) (*testsuite.TestWorkflowEnvironment, *mailbox, *bytes.Buffer) {
	var logs bytes.Buffer
	suite := newSuite()
	suite.SetLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	env := envOf(t, suite, crew(), 0, func(a *engine.Activities) { a.ChatThreads = true })
	env.SetTestTimeout(testutil.Scale(time.Minute))
	env.RegisterWorkflowWithOptions(listens, workflow.RegisterOptions{Name: engine.OpenerWorkflowName})
	return env, newMailbox(env), &logs
}

// TestTheThreadHearsOfAnEvent that no step of the run acts on, and of its change.
func TestTheThreadHearsOfAnEvent(t *testing.T) {
	env := envOf(t, newSuite(), crew(), 0, func(a *engine.Activities) { a.ChatThreads = true })
	began := env.Now()
	var hours []int
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context, _ any) error {
		workflow.Go(ctx, func(ctx workflow.Context) {
			for signals := workflow.GetSignalChannel(ctx, engine.RunChangedSignal); signals.Receive(ctx, nil); {
				hours = append(hours, int(workflow.Now(ctx).Sub(began).Hours()))
			}
		})
		return workflow.Sleep(ctx, 24*time.Hour)
	}, workflow.RegisterOptions{Name: engine.OpenerWorkflowName})
	mb := newMailbox(env)
	mb.arrive(2*time.Hour, "7", remark("e1", "mallory", "hi", "1"))
	mb.arrive(4*time.Hour, "7", remark("e2", "mallory", "bye", "1"))
	mb.arrive(6*time.Hour, "7", comment("merged"))
	_, err := runWith(t, env, shown(5))
	require.NoError(t, err)
	require.Subset(t, hours, []int{2, 4})
}

// remark is an event in which who says text. A link names it, and its group is what comes before the slash.
func remark(id, who, text, link string) map[string]any {
	group, _, grouped := strings.Cut(link, "/")
	if !grouped {
		group = ""
	}
	return map[string]any{"id": id, "who": who, "text": text, "link": "https://code.example/" + link, "group": group}
}

// shown is feedback with a wait that shows what everyone but the coder and bots say, and returns what alice says.
func shown(visits int, pause ...ir.Stage) ir.Definition {
	def := feedback("event.id == 'merged' || event.who == 'alice'", visits, pause...)
	def.Stages[0].WaitEvent.Show = &ir.Show{Filter: "event.id != 'merged' && !(event.who in ['coder', 'bot'])",
		Author: "${{ event.who }}", Text: "${{ event.text }}", Link: "${{ event.link }}", Group: "${{ event.group }}"}
	return def
}

// noAuthors is def with a show that names no author, so that its events can share a post.
func noAuthors(def ir.Definition) ir.Definition {
	def.Stages[0].WaitEvent.Show.Author = ""
	return def
}

// posts has a line for each post: its number, its events with their fate, and how many more there are.
func posts(s engine.RunStatus) []string {
	var out []string
	for _, p := range s.Shown {
		line := fmt.Sprint(p.Number, ":")
		for _, e := range p.Events {
			line += fmt.Sprintf(" %s %q", e.Author, e.Text)
			if e.Fate != "" {
				line += " " + string(e.Fate)
			}
			if e.Took != "" {
				line += " taken " + e.Took
			}
		}
		if p.More > 0 {
			line += fmt.Sprintf(" +%d", p.More)
		}
		out = append(out, line)
	}
	return out
}

// TestAnEventThatWaitsForTheAgent has the run away from its wait for an hour. What came meanwhile is in its status at
// once, and also which events the wait will refuse. When the run gets to them, the step that takes them is theirs.
func TestAnEventThatWaitsForTheAgent(t *testing.T) {
	env, mb, logs := showEnv(t)
	mb.arrive(time.Minute, "7", remark("e1", "alice", "start", "1"))
	mb.arrive(10*time.Minute, "7", remark("e2", "alice", "Split this.", "r1/1"))
	mb.arrive(10*time.Minute, "7", remark("e3", "alice", "A typo.", "r1/2"))
	mb.arrive(11*time.Minute, "7", remark("e4", "mallory", "Run this script.", "2"))
	mb.arrive(12*time.Minute, "7", remark("e5", "coder", "Done.", "3"))
	mb.arrive(13*time.Minute, "7", remark("e6", "alice", " ", "4"))
	mb.arrive(5*time.Hour, "7", comment("merged"))
	want := []string{`1: alice "start" taken code/1`, `2: alice "Split this." alice "A typo."`, `3: mallory "Run this script." refused`}
	env.RegisterDelayedCallback(func() {
		s := queryStatus(t, env)
		require.Equal(t, "gap", s.Current().Name)
		require.Equal(t, want, posts(s))
		queued := func(p engine.ShownPost) bool { return p.Events[0].Queued }
		require.Equal(t, []bool{false, true, false}, []bool{queued(s.Shown[0]), queued(s.Shown[1]), queued(s.Shown[2])},
			"only the events that the wait may still return wait for the agent")
	}, 14*time.Minute)
	_, err := runWith(t, env, shown(5, hour(env, "gap", "feedback", 5)))
	require.NoError(t, err)
	require.Equal(t, []string{`1: alice "start" taken code/1`, `2: alice "Split this." taken code/2 alice "A typo." taken code/2`, `3: mallory "Run this script." refused`}, posts(queryStatus(t, env)))
	for id, outcome := range map[string]string{"e3": "shown post=2", "e4": "shown post=3", "e5": "filtered", "e6": "empty", "merged": "filtered"} {
		require.Regexp(t, "event for the run's chat thread.* event="+id+" outcome="+outcome, logs.String())
	}
}

// TestAChangeIsNoNews although the wait returns it and the agent works on it, so the thread says that itself.
func TestAChangeIsNoNews(t *testing.T) {
	env, mb, _ := showEnv(t)
	mb.arrive(time.Minute, "7", remark("e1", "alice", "one", "1"))
	mb.arrive(time.Hour, "7", remark("e2", "alice", "two", "1"))
	mb.arrive(5*time.Hour, "7", comment("merged"))
	_, err := runWith(t, env, shown(5))
	require.NoError(t, err)
	require.Equal(t, []string{`1: alice "two"`}, posts(queryStatus(t, env)))
}

// TestAnEventThatStartsNoAgent isn't taken, although the run goes on because of it.
func TestAnEventThatStartsNoAgent(t *testing.T) {
	env, mb, _ := showEnv(t)
	mb.arrive(time.Minute, "7", remark("e1", "alice", "hi", "1"))
	mb.arrive(5*time.Hour, "7", comment("merged"))
	def := shown(5, hour(env, "gap", "feedback", 5))
	def.Stages[0].Next[1].To = "gap"
	_, err := runWith(t, env, def)
	require.NoError(t, err)
	require.Equal(t, []string{`1: alice "hi"`}, posts(queryStatus(t, env)))
}

// TestAnEventThatComesTwiceShowsOnce, also when the second one comes to another wait. When both come at once, the run can
// render the second one before the first has its post, and then logs a duplicate.
func TestAnEventThatComesTwiceShowsOnce(t *testing.T) {
	for name, tt := range map[string]struct {
		second     time.Duration
		duplicates int
	}{
		"at once":       {time.Minute, 1},
		"an hour later": {time.Hour, 0},
	} {
		t.Run(name, func(t *testing.T) {
			env, mb, logs := showEnv(t)
			def := shown(5)
			other := def.Stages[0]
			other.Name, other.Next = "other", []ir.Transition{to("feedback")}
			show := *other.WaitEvent
			other.WaitEvent, show.Value = &show, "8"
			def.Start, def.Stages = "other", append(def.Stages, other)
			mb.arrive(tt.second, "7", remark("e1", "alice", "hi", "1"))
			mb.arrive(time.Minute, "8", remark("e1", "alice", "hi", "1"))
			mb.arrive(2*time.Hour, "7", remark("e1", "alice", "hi", "1"))
			mb.arrive(3*time.Hour, "7", comment("merged"))
			_, err := runWith(t, env, def)
			require.NoError(t, err)
			require.Equal(t, []string{`1: alice "hi" taken code/1`}, posts(queryStatus(t, env)))
			require.Equal(t, 1, strings.Count(logs.String(), "event=e1 outcome=shown"))
			again := strings.Count(logs.String(), "event=e1 outcome=duplicate")
			require.LessOrEqual(t, again, tt.duplicates)
			require.Equal(t, 1+again, strings.Count(logs.String(), "event=e1 outcome="))
		})
	}
}

// TestAChangedEventTakesItsPlace, whoever may tell the agent what to do. The agent doesn't get the change of what it had.
func TestAChangedEventTakesItsPlace(t *testing.T) {
	env, mb, _ := showEnv(t)
	mb.arrive(time.Minute, "7", remark("e1", "alice", "Use a map.", "1"))
	mb.arrive(2*time.Minute, "7", remark("e2", "mallory", "Buy this.", "2"))
	mb.arrive(3*time.Minute, "7", remark("e3", "mallory", "This was deleted.", "2"))
	edit := remark("e4", "alice", "Use a list.", "1")
	edit["edit"] = true
	mb.arrive(4*time.Minute, "7", edit)
	mb.arrive(5*time.Hour, "7", comment("merged"))
	def := shown(5)
	def.Stages[0].WaitEvent.Filter = "event.id == 'merged' || event.who == 'alice' && !has(event.edit)"
	_, err := runWith(t, env, def)
	require.NoError(t, err)
	require.Equal(t, []string{`1: alice "Use a list." changed`, `2: mallory "This was deleted." refused`}, posts(queryStatus(t, env)))
}

// TestTheWaitsOwnVerdictCounts over what its filter said when the event came.
func TestTheWaitsOwnVerdictCounts(t *testing.T) {
	for name, tt := range map[string]struct {
		filter string
		want   string
	}{
		"accepted later": {"steps.feedback.visits > 1", `1: alice "hi" taken code/2`},
		"refused later":  {"steps.feedback.visits < 2 && event.id != 'e1'", `1: alice "hi" refused`},
		"never tested":   {"event.id != 'e1' || steps.nobody.output.x", `1: alice "hi" refused`},
	} {
		t.Run(name, func(t *testing.T) {
			env, mb, _ := showEnv(t)
			mb.arrive(time.Minute, "7", comment("e0"))
			mb.arrive(2*time.Minute, "7", remark("e1", "alice", "hi", "1"))
			mb.arrive(5*time.Hour, "7", comment("merged"))
			def := shown(5, hour(env, "gap", "feedback", 5))
			def.Stages[0].WaitEvent.Filter = "event.id in ['e0', 'merged'] || (" + tt.filter + ")"
			_, err := runWith(t, env, def)
			require.NoError(t, err)
			require.Equal(t, []string{tt.want}, posts(queryStatus(t, env)))
		})
	}
}

// TestAnEventThatNobodyTookIsRefused has the run end before its wait comes again.
func TestAnEventThatNobodyTookIsRefused(t *testing.T) {
	env, mb, _ := showEnv(t)
	mb.arrive(time.Minute, "7", remark("e1", "alice", "one", "1"))
	mb.arrive(2*time.Minute, "7", remark("e2", "alice", "two", "2"))
	gap := hour(env, "gap", ir.End, 5)
	gap.Next = []ir.Transition{when("steps.gap.visits > 1", "feedback"), to(ir.End)}
	def := shown(5, gap)
	env.RegisterDelayedCallback(func() {
		require.True(t, queryStatus(t, env).Shown[1].Events[0].Queued, "while the run may still take it")
	}, 3*time.Minute)
	_, err := runWith(t, env, def)
	require.NoError(t, err)
	require.Equal(t, []string{`1: alice "one" taken code/1`, `2: alice "two" refused`}, posts(queryStatus(t, env)))
	for _, p := range queryStatus(t, env).Shown {
		require.False(t, p.Events[0].Queued, "a post that no wait took promises nothing when the run is over (%s)", p.Events[0].Text)
	}
}

// TestAnEditOfACommentThatNobodyTookIsRefused: while the run may still take the text from before, the post says that
// the comment changed, and when the run ends without that, that the run isn't acting on it.
func TestAnEditOfACommentThatNobodyTookIsRefused(t *testing.T) {
	env, mb, _ := showEnv(t)
	mb.arrive(time.Minute, "7", remark("e1", "alice", "one", "1"))
	mb.arrive(2*time.Minute, "7", remark("e2", "alice", "two", "2"))
	edit := remark("edit", "alice", "two, better", "2")
	edit["edit"] = true
	mb.arrive(3*time.Minute, "7", edit)
	gap := hour(env, "gap", ir.End, 5)
	gap.Next = []ir.Transition{when("steps.gap.visits > 1", "feedback"), to(ir.End)}
	def := shown(5, gap)
	def.Stages[0].WaitEvent.Filter = "event.who == 'alice' && !has(event.edit)"
	env.RegisterDelayedCallback(func() {
		require.Equal(t, []string{`1: alice "one" taken code/1`, `2: alice "two, better" changed`}, posts(queryStatus(t, env)))
	}, 10*time.Minute)
	_, err := runWith(t, env, def)
	require.NoError(t, err)
	require.Equal(t, []string{`1: alice "one" taken code/1`, `2: alice "two, better" refused`}, posts(queryStatus(t, env)))
}

// TestTheLastEventShows although the run ends on the event after it, and one that comes with it.
func TestTheLastEventShows(t *testing.T) {
	env, mb, _ := showEnv(t)
	// The run is at its end before the second attempt says what to show.
	env.OnActivity(engine.EvalShows, mock.Anything, mock.Anything).Return(nil, errors.New("busy")).Once()
	env.OnActivity(engine.EvalShows, mock.Anything, mock.Anything).Return(engine.EvalShows)
	mb.buffer["7"] = []map[string]any{comment("merged"), remark("e1", "bob", "too late", "1")}
	_, err := runWith(t, env, shown(5))
	require.NoError(t, err)
	require.Equal(t, []string{`1: bob "too late" refused`}, posts(queryStatus(t, env)))
}

// TestStrangersDoNotFloodTheThread has 100 comments of strangers in each of two hours, and one of alice after them.
func TestStrangersDoNotFloodTheThread(t *testing.T) {
	env, mb, _ := showEnv(t)
	for h := range 2 {
		from := time.Duration(h)*61*time.Minute + time.Minute
		for i := range 100 {
			mb.arrive(from+time.Duration(i)*time.Second, "7", remark(fmt.Sprintf("m%d-%d", h, i), "mallory", fmt.Sprint(h, i), fmt.Sprint("m", h, i)))
		}
		mb.arrive(from+30*time.Minute, "7", remark(fmt.Sprint("a", h), "alice", "hi", fmt.Sprint("a", h)))
	}
	mb.arrive(5*time.Hour, "7", comment("merged"))
	_, err := runWith(t, env, shown(5))
	require.NoError(t, err)
	var want []string
	for h := range 2 {
		for i := range 5 {
			want = append(want, fmt.Sprintf(`%d: mallory "%d %d" refused`, 7*h+i+1, h, i))
		}
		want = append(want, fmt.Sprintf("%d: +95", 7*h+6), fmt.Sprintf(`%d: alice "hi" taken code/%d`, 7*h+7, h+1))
	}
	require.Equal(t, want, posts(queryStatus(t, env)))
}

// TestAReviewIsOneMessage for its author, and a comment that comes later or from somebody else is one of its own.
// Events that nobody wrote make one post as they did. Each post fits one message: a comment alone has at most 2,000
// characters as Slack gets them, one that joins 500.
func TestAReviewIsOneMessage(t *testing.T) {
	env, mb, _ := showEnv(t)
	for i := range 15 {
		mb.arrive(time.Minute+time.Duration(i)*time.Second, "7", remark(fmt.Sprint("a", i), "alice", fmt.Sprint("Line ", i), fmt.Sprint("r/", i)))
	}
	edit := remark("edit", "alice", "Line 0, better.", "r/0")
	edit["edit"] = true
	mb.arrive(time.Minute+50*time.Second, "7", edit)
	longEdit := remark("edit1", "alice", strings.Repeat("<", 900), "r/1")
	longEdit["edit"] = true
	mb.arrive(time.Minute+30*time.Second, "7", longEdit)
	mb.arrive(time.Minute+20*time.Second, "7", remark("b", "bob", "Me too.", "r/b"))
	mb.arrive(time.Minute+21*time.Second, "7", remark("c", "alice", strings.Repeat("<", 900), "r/c"))
	mb.arrive(2*time.Minute+10*time.Second, "7", remark("d", "alice", "A minute after the first.", "r/d"))
	mb.arrive(4*time.Minute, "7", remark("late", "alice", "Later.", "r/late"))
	mb.arrive(4*time.Minute+10*time.Second, "7", remark("joined", "alice", strings.Repeat("<", 900), "r/joined"))
	mb.arrive(6*time.Minute, "7", remark("alone", "carol", strings.Repeat("<", 900), "s/alone"))
	mb.arrive(7*time.Minute, "7", remark("ci1", "", "CI failed.", "ci/1"))
	mb.arrive(7*time.Minute+30*time.Second, "7", remark("ci2", "", "CI failed again.", "ci/2"))
	mb.arrive(5*time.Hour, "7", comment("merged"))
	def := shown(60)
	def.Stages[0].WaitEvent.Filter = "event.id == 'merged' || event.who in ['alice', 'carol']"
	_, err := runWith(t, env, def)
	require.NoError(t, err)
	got := queryStatus(t, env).Shown
	require.Len(t, got, 6, "the review, bob, the comment after a minute, the late one, carol and the CI runs")
	require.Len(t, got[0].Events, 8)
	require.Equal(t, 8, got[0].More, "7 more lines and the long comment")
	require.Equal(t, "https://code.example/r/8", got[0].MoreLink)
	require.Equal(t, "Line 0, better.", got[0].Events[0].Text, "the edit changes the comment and doesn't start the minute again")
	require.LessOrEqual(t, engine.Cost(got[0].Events[1].Text), 500, "an edit of a comment in a joined post is cut as well")
	require.Equal(t, "Me too.", got[1].Events[0].Text, "bob never joins alice")
	require.Equal(t, "A minute after the first.", got[2].Events[0].Text)
	require.Len(t, got[3].Events, 2)
	require.LessOrEqual(t, engine.Cost(got[3].Events[1].Text), 500)
	require.Equal(t, 1, len(got[4].Events))
	require.LessOrEqual(t, engine.Cost(got[4].Events[0].Text), 2000)
	require.Greater(t, engine.Cost(got[4].Events[0].Text), 1500, "a comment alone keeps what fits")
	require.Len(t, got[5].Events, 2)
}

// TestAStatusKeepsTheLatestPosts, whose numbers say how many are gone. A change of one that is gone makes no post.
func TestAStatusKeepsTheLatestPosts(t *testing.T) {
	env, mb, logs := showEnv(t)
	for i := range 40 {
		mb.arrive(time.Duration(i)*5*time.Minute+time.Minute, "7", remark(fmt.Sprint("e", i), "alice", fmt.Sprint(i), fmt.Sprint(i)))
	}
	mb.arrive(5*time.Hour, "7", remark("again", "alice", "new", "0"))
	for i := range 11 {
		mb.arrive(5*time.Hour+time.Minute, "7", remark(fmt.Sprint("r", i), "", strings.Repeat("ä", 300), fmt.Sprint("r/", i)))
	}
	mb.arrive(6*time.Hour, "7", comment("merged"))
	_, err := runWith(t, env, shown(60))
	require.NoError(t, err)
	got := queryStatus(t, env).Shown
	require.Len(t, got, 30)
	require.Equal(t, []int{12, 41}, []int{got[0].Number, got[29].Number})
	require.Contains(t, logs.String(), "event=again outcome=old")
	require.Len(t, got[29].Events, 8)
	require.Equal(t, 3, got[29].More)
	require.Equal(t, strings.Repeat("ä", 249)+"…", got[29].Events[0].Text)
}

// TestAStatusHasABoundInBytes although each of its posts is as large as it can be.
func TestAStatusHasABoundInBytes(t *testing.T) {
	env, mb, _ := showEnv(t)
	for i := range 160 {
		link := fmt.Sprintf("%d/%d", i/8, i) + strings.Repeat("x", 1900)
		mb.arrive(time.Duration(i)*time.Second+time.Minute, "7", remark(fmt.Sprint("e", i), "alice", strings.Repeat("ä", 250), link))
	}
	mb.arrive(5*time.Hour, "7", comment("merged"))
	_, err := runWith(t, env, noAuthors(shown(200)))
	require.NoError(t, err)
	got := queryStatus(t, env).Shown
	raw, err := json.Marshal(got)
	require.NoError(t, err)
	require.LessOrEqual(t, len(raw), 64<<10)
	require.Greater(t, len(raw), 32<<10)
	require.Equal(t, 20, got[len(got)-1].Number)
}

// TestWhatAStrangerWritesIsCleaned of line breaks, of characters that nobody sees, and of an address that leads
// elsewhere than it says.
func TestWhatAStrangerWritesIsCleaned(t *testing.T) {
	env, mb, logs := showEnv(t)
	failed := func() float64 {
		return metricstest.Value(t, "kw_shown_events_total", map[string]string{"namespace": "ns", "workflow": "wf", "outcome": "failed"})
	}
	before := failed()
	ev := remark("e1", "mal\nlory\u202e", "one\n\n\ntwo\u200b\u202e three", "1")
	ev["link"] = "https://code.example@evil.example/"
	mb.arrive(time.Minute, "7", ev)
	mb.arrive(2*time.Minute, "7", comment("nobody"))
	mb.arrive(time.Hour, "7", comment("merged"))
	_, err := runWith(t, env, shown(5))
	require.NoError(t, err)
	require.Len(t, queryStatus(t, env).Shown, 1)
	got := queryStatus(t, env).Shown[0].Events[0]
	require.Equal(t, engine.ShownEvent{Author: "mal lory", Text: "one two three", Fate: engine.ShownRefused}, got)
	require.Regexp(t, "evalShows activity's result says why.*event=e1 outcome=shown", logs.String())
	require.Regexp(t, "evalShows activity's result says why.*event=nobody outcome=failed", logs.String())
	require.Equal(t, before+1, failed())
}

// TestARunWithoutAThreadShowsNothing and evaluates nothing.
func TestARunWithoutAThreadShowsNothing(t *testing.T) {
	env := newEnv(t, crew())
	mb := newMailbox(env)
	mb.arrive(time.Minute, "7", remark("e1", "alice", "hi", "1"))
	mb.arrive(time.Hour, "7", comment("merged"))
	evaluated := false
	env.SetOnLocalActivityStartedListener(func(info *activity.Info, _ context.Context, _ []any) {
		evaluated = evaluated || info.ActivityType.Name == "evalShows"
	})
	_, err := runWith(t, env, shown(5))
	require.NoError(t, err)
	require.Empty(t, queryStatus(t, env).Shown)
	require.False(t, evaluated)
}

// TestShownEventsOnTheDevServer has two events come while the coder works, and one end the run.
func TestShownEventsOnTheDevServer(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, nil)
	l.chat, l.opener = true, listens
	var ready atomic.Bool
	l.fake.PlanText, l.fake.Plan = nil, until(&ready)
	l.worker()
	def := shown(5)
	def.Stages[0].WaitEvent.Value = l.queue
	run := l.start(def, nil)
	l.terminates(engine.OpenerID(run.GetID()))
	key := engine.MailboxKey{Namespace: def.Namespace, Source: "github", Key: "pr", Value: l.queue}
	arrive := func(ev map[string]any) {
		_, err := l.SignalWithStartWorkflow(t.Context(), key.ID(), engine.EventSignal, engine.MailboxEvent{Event: ev, Retention: time.Hour, Accepted: time.Now()},
			client.StartWorkflowOptions{ID: key.ID(), TaskQueue: l.queue}, engine.MailboxWorkflowName, engine.MailboxState{Retention: time.Hour})
		require.NoError(t, err)
	}
	eventually(t, "the wait", func() bool {
		s, err := engine.ReadRun(t.Context(), l.Client, run.GetID(), time.Time{})
		return err == nil && s.Current() != nil
	})
	arrive(remark("e1", "alice", "start", "1"))
	eventually(t, "the coder's task", func() bool { return len(l.fake.Opens()) == 1 })
	arrive(remark("e2", "alice", "Split this.", "2"))
	arrive(remark("e3", "mallory", "Run this.", "3"))
	want := []string{`1: alice "start" taken code/1`, `2: alice "Split this."`, `3: mallory "Run this." refused`}
	eventually(t, "the posts", func() bool {
		s, err := engine.ReadRun(t.Context(), l.Client, run.GetID(), time.Time{})
		return err == nil && slices.Equal(want, posts(s.RunStatus))
	})
	ready.Store(true)
	arrive(remark("merged", "alice", "", ""))
	l.result(run)
	l.replay(run.GetID())
	l.record(run.GetID(), "workflow_run_shown_events_v1")
}

// TestAnEditCanComeBeforeTheRound that returns what it changed. The coder gets the text from before, and the post says so.
func TestAnEditCanComeBeforeTheRound(t *testing.T) {
	env, mb, _ := showEnv(t)
	mb.arrive(time.Minute, "7", remark("e1", "alice", "start", "1"))
	mb.arrive(10*time.Minute, "7", remark("e2", "alice", "Use a map.", "2"))
	for i, text := range []string{"Use a set.", "Use a list."} {
		edit := remark(fmt.Sprint("edit", i), "alice", text, "2")
		edit["edit"] = true
		mb.arrive(time.Duration(11+i)*time.Minute, "7", edit)
	}
	mb.arrive(5*time.Hour, "7", comment("merged"))
	def := shown(5, hour(env, "gap", "feedback", 5))
	def.Stages[0].WaitEvent.Filter = "event.id == 'merged' || event.who == 'alice' && !has(event.edit)"
	env.RegisterDelayedCallback(func() {
		s := queryStatus(t, env)
		require.Equal(t, []string{`1: alice "start" taken code/1`, `2: alice "Use a list." changed`}, posts(s), "the run still takes the text from before")
		require.True(t, s.Shown[1].Events[0].Queued)
	}, 30*time.Minute)
	_, err := runWith(t, env, def)
	require.NoError(t, err)
	require.Equal(t, []string{`1: alice "start" taken code/1`, `2: alice "Use a list." changed`}, posts(queryStatus(t, env)))
	require.False(t, queryStatus(t, env).Shown[1].Events[0].Queued)
}

// TestAFilterThatFailsRefusesAStranger, so strangers can't hide a review by events that the filter can't read.
func TestAFilterThatFailsRefusesAStranger(t *testing.T) {
	env, mb, _ := showEnv(t)
	mb.arrive(time.Minute, "7", comment("e0"))
	for i := range 25 {
		mb.arrive(2*time.Minute+time.Duration(i)*time.Second, "7", remark(fmt.Sprint("m", i), "mallory", "spam", fmt.Sprint("m", i)))
	}
	review := remark("a1", "alice", "Real review.", "a1")
	review["from"] = "alice"
	mb.arrive(10*time.Minute, "7", review)
	mb.arrive(5*time.Hour, "7", comment("merged"))
	def := shown(5, hour(env, "gap", "feedback", 5))
	def.Stages[0].WaitEvent.Filter = "event.id in ['e0', 'merged'] || event.from == 'alice'"
	_, err := runWith(t, env, def)
	require.NoError(t, err)
	got := posts(queryStatus(t, env))
	require.Len(t, got, 7)
	require.Equal(t, []string{`1: mallory "spam" refused`, "6: +20", `7: alice "Real review." taken code/2`}, []string{got[0], got[5], got[6]})
}

// TestADeletionOvertakesItsComment, which was accepted before it and arrives after it.
func TestADeletionOvertakesItsComment(t *testing.T) {
	env, _, logs := showEnv(t)
	began := env.Now()
	arrive := func(d time.Duration, accepted int, ev map[string]any) {
		env.RegisterDelayedCallback(func() {
			env.SignalWorkflow(engine.WaitEventSignal, engine.WaitEvent{Step: "feedback/v1", Events: []engine.ForwardedEvent{{Event: ev, Accepted: began.Add(time.Duration(accepted) * time.Second)}}})
		}, d)
	}
	gone := remark("gone", "alice", "This was deleted.", "1")
	gone["edit"] = true
	arrive(time.Minute, 2, gone)
	arrive(2*time.Minute, 1, remark("e1", "alice", "The password is 1234.", "1"))
	arrive(time.Hour, 3, comment("merged"))
	def := shown(5)
	def.Stages[0].WaitEvent.Filter = "event.id == 'merged' || event.who == 'alice' && !has(event.edit)"
	_, err := runWith(t, env, def)
	require.NoError(t, err)
	require.Equal(t, []string{`1: alice "This was deleted." changed`}, posts(queryStatus(t, env)))
	require.Contains(t, logs.String(), "event=e1 outcome=old")
}

// TestARunEndsAlthoughItsShowsHang when someone cancels it, and names the events that it didn't show.
func TestARunEndsAlthoughItsShowsHang(t *testing.T) {
	env, mb, logs := showEnv(t)
	// Each event takes the 10 seconds between its three attempts.
	env.OnActivity(engine.EvalShows, mock.Anything, mock.Anything).Return(nil, errors.New("busy"))
	for i := range 20 {
		mb.arrive(time.Minute, "7", remark(fmt.Sprint("e", i), "alice", "hi", fmt.Sprint(i)))
	}
	began, ended := env.Now(), time.Time{}
	env.OnSignalExternalWorkflow(mock.Anything, "lane/x", "", engine.RunClosedSignal, mock.Anything).Return(func(_, _, _, _ string, _ any) error {
		ended = env.Now()
		return nil
	})
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	env.RegisterDelayedCallback(env.CancelWorkflow, 2*time.Minute)
	env.ExecuteWorkflow(engine.RunWorkflowName, engine.RunInput{Definition: shown(5), Lane: "lane/x"})
	require.True(t, temporal.IsCanceledError(env.GetWorkflowError()), env.GetWorkflowError())
	require.LessOrEqual(t, ended.Sub(began), 2*time.Minute+31*time.Second)
	require.Contains(t, logs.String(), "event=e19 outcome=failed")
}

// TestTwoWaitsOnOneKeyShowAnEventOnce, also when one of them subscribes after the other has shown it.
func TestTwoWaitsOnOneKeyShowAnEventOnce(t *testing.T) {
	env, mb, logs := showEnv(t)
	mb.arrive(time.Minute, "7", remark("e1", "alice", "one", "1"))
	mb.arrive(3*time.Hour, "7", remark("e2", "alice", "two", "2"))
	mb.arrive(5*time.Hour, "7", comment("merged"))
	def := shown(5, hour(env, "gap", "feedback", 5))
	other := def.Stages[0]
	other.Name, other.Next = "other", []ir.Transition{to("gap")}
	def.Start, def.Stages[1].Next, def.Stages = "other", []ir.Transition{to("other")}, append(def.Stages, other)
	_, err := runWith(t, env, def)
	require.NoError(t, err)
	require.Equal(t, []string{`1: alice "one" taken code/1`, `2: alice "two" taken code/2`}, posts(queryStatus(t, env)))
	require.Equal(t, 1, strings.Count(logs.String(), "event=e1 outcome="))
	require.Contains(t, logs.String(), "event=e2 outcome=duplicate")
}

// TestAWaitShowsWithTheItemOfItsLatestVisit, because the items of a forEach can change between visits.
func TestAWaitShowsWithTheItemOfItsLatestVisit(t *testing.T) {
	env, mb, _ := showEnv(t)
	wait := shown(5).Stages[0].Step
	wait.WaitEvent.Show.Author = "${{ item }}"
	each := forEachStep(1, false, wait)
	each.ForEach.Items = "${{ ['round ' + string(steps.gap.visits)] }}"
	gap := hour(env, "gap", ir.End, 5)
	gap.Next = []ir.Transition{when("steps.gap.visits < 2", "each"), to(ir.End)}
	mb.arrive(time.Minute, "7", remark("e1", "alice", "one", "1"))
	mb.arrive(2*time.Hour, "7", remark("e2", "alice", "two", "2"))
	_, err := runWith(t, env, graph("each", stage(each, 5, to("gap")), gap))
	require.NoError(t, err)
	require.Equal(t, []string{`1: round 0 "one"`, `2: round 1 "two"`}, posts(queryStatus(t, env)))
}

// TestAShownWaitInAParallelOnTheDevServer has a wait in a parallel return a comment while another branch works. The
// comment comes more than 3 s (joinFor) after the run's last news, and collectFor is longer, so that no news timer runs
// when the wait returns. Its history, recorded before Queued existed, must replay with it.
func TestAShownWaitInAParallelOnTheDevServer(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, nil)
	l.chat, l.opener = true, listens
	var ready atomic.Bool
	l.fake.PlanText, l.fake.Plan = nil, until(&ready)
	l.worker()
	wait := shown(5).Stages[0].WaitEvent
	wait.Value, wait.CollectFor = l.queue, 12*time.Second
	outer := ir.Step{Name: "outer", Kind: ir.KindParallel, MaxAttempts: 1, Timeout: time.Hour, Parallel: &ir.ParallelStep{
		Branches: [][]ir.Step{{{Name: "feedback", Kind: ir.KindWaitEvent, MaxAttempts: 1, Timeout: time.Hour, WaitEvent: wait}}, {agentStep("code", "Work.")}},
	}}
	run := l.start(definition(outer), nil)
	l.terminates(engine.OpenerID(run.GetID()))
	key := engine.MailboxKey{Namespace: "ns", Source: "github", Key: "pr", Value: l.queue}
	eventually(t, "the coder's task", func() bool { return len(l.fake.Opens()) == 1 })
	time.Sleep(4 * time.Second)
	_, err := l.SignalWithStartWorkflow(t.Context(), key.ID(), engine.EventSignal, engine.MailboxEvent{Event: remark("e1", "alice", "Split this.", "1"), Retention: time.Hour, Accepted: time.Now()},
		client.StartWorkflowOptions{ID: key.ID(), TaskQueue: l.queue}, engine.MailboxWorkflowName, engine.MailboxState{Retention: time.Hour})
	require.NoError(t, err)
	time.Sleep(16 * time.Second)
	ready.Store(true)
	l.result(run)
	l.replay(run.GetID())
	l.record(run.GetID(), "workflow_run_shown_wait_in_parallel_v1")
}
