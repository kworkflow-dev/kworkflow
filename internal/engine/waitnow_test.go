package engine_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

const (
	review    = "Review pull request #7 and merge it, or comment there if you want changes"
	greenOpen = "Waiting for a green CI and Lint on the newest commit"
)

func pullRequestEvent(id, kind string, data map[string]any) map[string]any {
	return map[string]any{"id": id, "type": kind, "data": data}
}

// pushed is a push of the commit sha, which GitHub dates minute.
func pushed(id, sha string, minute int) map[string]any {
	return pullRequestEvent(id, "pull_request.synchronize", map[string]any{"pull_request": map[string]any{
		"head": map[string]any{"sha": sha}, "updated_at": fmt.Sprintf("2026-01-02T03:%02d:00Z", minute),
	}})
}

func checkRun(id, name, sha, conclusion string) map[string]any {
	return attempt(id, 1, name, sha, conclusion)
}

func attempt(run string, n int, name, sha, conclusion string) map[string]any {
	return pullRequestEvent(fmt.Sprint(run, "/", n), "workflow_run.completed", map[string]any{"workflow_run": map[string]any{
		"id": run, "run_attempt": n, "run_number": 1, "event": "pull_request", "workflow_id": name, "name": name, "head_sha": sha, "conclusion": conclusion,
		"html_url": "https://github.com/" + run,
	}})
}

func commented(id, login string) map[string]any {
	return pullRequestEvent(id, "issue_comment.created", map[string]any{"sender": map[string]any{"login": login}, "comment": map[string]any{"body": id, "html_url": "https://github.com/" + id}})
}

// feedbackExample is examples/pull-request-feedback with its plan approved after an hour, and its pull request 7 open
// at the commit s1.
func feedbackExample(t *testing.T) (*mailbox, func() (*runResult, error), func(time.Duration) *engine.RunStatus) {
	t.Helper()
	env := newEnv(t, fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{reply("ok")} }))
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(&engine.Decision{Approved: true}, nil)
	mb := newMailbox(env)
	mb.buffer["o/r:kw/issue-3"] = []map[string]any{pullRequestEvent("opened", "pull_request.opened", map[string]any{
		"repository":   map[string]any{"full_name": "o/r"},
		"pull_request": map[string]any{"number": 7, "merged": false, "head": map[string]any{"sha": "s1", "repo": map[string]any{"full_name": "o/r"}}},
	})}
	start := func() (*runResult, error) {
		return run(t, env, *example(t, "pull-request-feedback"), map[string]any{"issue": 3, "repo": "o/r", "title": "Fix it"})
	}
	return mb, start, func(d time.Duration) *engine.RunStatus { return statusAt(t, env, d) }
}

// TestAWaitsTextsFollowWhatArrived runs examples/pull-request-feedback. The wait says which checks have no green run
// on the newest commit, and asks for the review once none is left, whatever the order of the events and of the visits.
func TestAWaitsTextsFollowWhatArrived(t *testing.T) {
	mb, start, at := feedbackExample(t)
	type moment struct {
		what, now, asks string
		rounds          int
		status          *engine.RunStatus
	}
	var moments []*moment
	clock := 2 * time.Hour
	then := func(what, now, asks string, rounds int, events ...map[string]any) {
		clock += 10 * time.Minute
		for _, ev := range events {
			mb.arrive(clock, "o/r#7", ev)
		}
		moments = append(moments, &moment{what, now, asks, rounds, at(clock + 5*time.Minute)})
	}
	then("nothing came", greenOpen, "", 1)
	then("one check is green", "Waiting for a green CI on the newest commit", "", 1, checkRun("l1", "Lint", "s1", "success"))
	then("the other is green", "", review, 1, checkRun("c1", "CI", "s1", "success"))
	then("a stranger's comment, which the filter refuses", "", review, 1, commented("m0", "mallory"))
	then("a comment that needs no push", "", review, 2, commented("m1", "alice"))
	then("GitHub sends an event again", "", review, 2, checkRun("c1", "CI", "s1", "success"))
	then("a push", greenOpen, "", 2, pushed("p2", "s2", 2))
	then("a late green run of the old commit", greenOpen, "", 2, checkRun("c1b", "CI", "s1", "success"))
	then("a cancelled run", greenOpen, "", 2, checkRun("c2", "CI", "s2", "cancelled"))
	then("the run again, green", "Waiting for a green Lint on the newest commit", "", 2, attempt("c2", 2, "CI", "s2", "success"))
	then("a failed check, and the coder pushes nothing", "Waiting for a green Lint on the newest commit", "", 3, checkRun("l2", "Lint", "s2", "failure"))
	then("the coder's push", greenOpen, "", 3, pushed("p3", "s3", 3))
	then("the checks in the other order", "Waiting for a green Lint on the newest commit", "", 3, checkRun("c3", "CI", "s3", "success"))
	then("all green again", "", review, 3, checkRun("l3", "Lint", "s3", "skipped"))
	mb.arrive(clock+time.Hour, "o/r#7", pullRequestEvent("merged", "pull_request.closed", map[string]any{"pull_request": map[string]any{"number": 7, "merged": true}}))

	res, err := start()
	require.NoError(t, err)
	require.Equal(t, true, res.Output["merged"])
	for _, m := range moments {
		now := m.status.Current()
		require.NotNil(t, now, m.what)
		require.Equal(t, "feedback", now.Name, m.what)
		require.Equal(t, [2]string{m.now, m.asks}, [2]string{now.Now, now.Asks}, m.what)
		require.Equal(t, m.rounds, now.Times, m.what)
		require.Equal(t, m.asks != "", now.AsksSomeone(), m.what)
	}
	// The wait began to ask in its first visit and in its third, and its second began with the question.
	asked := func(i int) bool { return moments[i].status.Current().Asked != nil }
	require.Equal(t, []bool{true, false, true}, []bool{asked(2), asked(4), asked(13)})
}

// TestAMergeEndsAWaitWhoseChecksNeverReport. Until then the wait names the checks that it has no result of.
func TestAMergeEndsAWaitWhoseChecksNeverReport(t *testing.T) {
	mb, start, at := feedbackExample(t)
	late := at(200 * time.Hour)
	mb.arrive(201*time.Hour, "o/r#7", pullRequestEvent("merged", "pull_request.closed", map[string]any{"pull_request": map[string]any{"number": 7, "merged": true}}))
	res, err := start()
	require.NoError(t, err)
	require.Equal(t, true, res.Output["merged"])
	require.Equal(t, greenOpen, late.Current().Now)
	require.Empty(t, late.Current().Asks)
}

// TestAWaitsTextThatFailsLosesNoEvent. The wait takes its events as before. While now fails, the wait asks nobody,
// so the thread shows the description.
func TestAWaitsTextThatFailsLosesNoEvent(t *testing.T) {
	for name, tt := range map[string]struct{ now, asks, wantNow, wantAsks string }{
		"now fails":          {"${{ arrived[5].id }}", "Look at it", "", ""},
		"asks fails":         {"", "${{ arrived[5].id }}", "", ""},
		"both fail":          {"${{ arrived[5].id }}", "${{ arrived.nope }}", "", ""},
		"now hides asks":     {"${{ string(arrived.size()) }} came", "Look at it", "1 came", ""},
		"an empty now":       {"${{ arrived.size() > 0 ? '' : 'Nothing came' }}", "Look at ${{ arrived[0].id }}", "", "Look at e1"},
		"now without a hole": {"Waiting", "Look at it", "Waiting", ""},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, crew())
			mb := newMailbox(env)
			def := feedback("event.id == 'merged'", 5)
			w := def.Stages[0].WaitEvent
			w.Now, w.Asks, w.Live = tt.now, tt.asks, true
			mb.arrive(time.Minute, "7", comment("e1"))
			waiting := statusAt(t, env, 30*time.Minute)
			mb.arrive(time.Hour, "7", comment("merged"))
			res, err := run(t, env, def, nil)
			require.NoError(t, err)
			require.Equal(t, [2]string{tt.wantNow, tt.wantAsks}, [2]string{waiting.Current().Now, waiting.Current().Asks})
			require.Equal(t, "merged", eventID(res, "feedback"))
		})
	}
}

// TestTheExamplesChecksAreGreen runs examples/pull-request-feedback. Lint is green on the commit s1, and the wait
// asks for the review only when CI is too. CI is green when its last attempts on the newest commit, without the
// cancelled ones, have a green one and none that failed.
func TestTheExamplesChecksAreGreen(t *testing.T) {
	const ci = "Waiting for a green CI on the newest commit"
	run := func(id string, n int, conclusion string) map[string]any {
		return attempt(id, n, "CI", "s1", conclusion)
	}
	// later is a run that GitHub started after the others, for trigger.
	later := func(id, trigger, conclusion string) map[string]any {
		ev := run(id, 1, conclusion)
		maps.Copy(ev["data"].(map[string]any)["workflow_run"].(map[string]any), map[string]any{"run_number": 2, "event": trigger})
		return ev
	}
	other := later("b", "pull_request", "success")
	other["data"].(map[string]any)["workflow_run"].(map[string]any)["workflow_id"] = "another workflow named CI"
	for name, tt := range map[string]struct {
		events []map[string]any
		now    string
	}{
		"green, then the run again fails":             {[]map[string]any{run("a", 1, "success"), run("a", 2, "failure")}, ci},
		"green, then the run again is cancelled":      {[]map[string]any{run("a", 1, "success"), run("a", 2, "cancelled")}, ci},
		"red, then the run again is green":            {[]map[string]any{run("a", 1, "failure"), run("a", 2, "success")}, ""},
		"the attempts come in the other order":        {[]map[string]any{run("a", 2, "success"), run("a", 1, "failure")}, ""},
		"two runs, one red and one green":             {[]map[string]any{run("a", 1, "success"), run("b", 1, "failure")}, ci},
		"a run that a newer green one cancelled":      {[]map[string]any{run("a", 1, "cancelled"), run("b", 1, "success")}, ""},
		"red, then a new run is green":                {[]map[string]any{run("a", 1, "failure"), later("b", "pull_request", "success")}, ""},
		"the new run comes first":                     {[]map[string]any{later("b", "pull_request", "success"), run("a", 1, "failure")}, ""},
		"green, then a new run is red":                {[]map[string]any{run("a", 1, "success"), later("b", "pull_request", "failure")}, ci},
		"green, then a new run is cancelled":          {[]map[string]any{run("a", 1, "success"), later("b", "pull_request", "cancelled")}, ""},
		"red, and green for another trigger":          {[]map[string]any{run("a", 1, "failure"), later("b", "push", "success")}, ci},
		"red, and another workflow named CI is green": {[]map[string]any{run("a", 1, "failure"), other}, ci},
		"a conclusion that is neither":                {[]map[string]any{run("a", 1, "success"), run("b", 1, "timed_out")}, ci},
		"a green run of another commit":               {[]map[string]any{attempt("a", 1, "CI", "s0", "success")}, ci},
		"the older push comes last, and is green":     {[]map[string]any{pushed("p3", "s3", 3), pushed("p1", "s1", 1), run("a", 1, "success")}, greenOpen},
		"the older push comes last, the newer is green": {[]map[string]any{
			pushed("p3", "s3", 3), pushed("p1", "s1", 1), attempt("a", 1, "CI", "s3", "success"), attempt("l3", 1, "Lint", "s3", "success"),
		}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			mb, start, at := feedbackExample(t)
			mb.arrive(2*time.Hour, "o/r#7", checkRun("l", "Lint", "s1", "success"))
			for i, ev := range tt.events {
				mb.arrive(2*time.Hour+time.Duration(i+1)*time.Minute, "o/r#7", ev)
			}
			end := at(5 * time.Hour)
			mb.arrive(6*time.Hour, "o/r#7", pullRequestEvent("merged", "pull_request.closed", map[string]any{"pull_request": map[string]any{"number": 7, "merged": true}}))
			_, err := start()
			require.NoError(t, err)
			asks := ""
			if tt.now == "" {
				asks = review
			}
			require.Equal(t, [2]string{tt.now, asks}, [2]string{end.Current().Now, end.Current().Asks})
		})
	}
}

// TestAWaitsTextsReadOnlyTheirOwnKeysEvents. The second visit waits on another key value, which has no green event,
// and its first Subscribe fails.
func TestAWaitsTextsReadOnlyTheirOwnKeysEvents(t *testing.T) {
	env := newEnv(t, crew())
	var a *engine.Activities
	calls, path := 0, ""
	env.OnActivity(a.Subscribe, mock.Anything, mock.Anything).Return(func(_ context.Context, in engine.SubscribeInput) error {
		calls++
		path = in.Subscriber.Step
		switch calls {
		case 1:
			env.SignalWorkflow(engine.WaitEventSignal, forwarded(path, map[string]any{"id": "green"}))
		case 2:
			return errors.New("the mailbox is slow")
		}
		return nil
	})
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.UnsubscribeSignal, mock.Anything).Return(nil)
	def := feedback("event.id == 'go'", 5)
	w := def.Stages[0].WaitEvent
	w.Value, w.Live = "pr${{ string(steps.feedback.visits) }}", true
	w.Now = "${{ arrived.exists(e, e.id == 'green') ? '' : 'Waiting for green' }}"
	w.Asks = "Merge it"
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(engine.WaitEventSignal, forwarded(path, map[string]any{"id": "go"}))
	}, time.Minute)
	first := statusAt(t, env, 30*time.Second)
	var second []*engine.RunStatus
	for d := 100 * time.Millisecond; d < 3*time.Second; d += 400 * time.Millisecond {
		second = append(second, statusAt(t, env, time.Minute+d))
	}
	second = append(second, statusAt(t, env, time.Hour))
	env.RegisterDelayedCallback(env.CancelWorkflow, 2*time.Hour)
	_, err := run(t, env, def, nil)
	require.ErrorContains(t, err, "canceled")
	require.GreaterOrEqual(t, calls, 3)
	require.Equal(t, [2]string{"", "Merge it"}, [2]string{first.Current().Now, first.Current().Asks})
	for i, s := range second {
		now := s.Current()
		require.Equal(t, "feedback", now.Name, i)
		require.Equal(t, 2, now.Times, i)
		require.Equal(t, [2]string{"Waiting for green", ""}, [2]string{now.Now, now.Asks}, i)
	}
}

// TestAWaitsTextThatFailsIsInTheRunsTrace as an event of the run's span that names the field, once for the three
// evaluations that fail and once more when it fails again.
func TestAWaitsTextThatFailsIsInTheRunsTrace(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	tracer, err := engine.NewTracingInterceptor(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)).Tracer("test"))
	require.NoError(t, err)
	env := newEnv(t, crew())
	env.SetWorkerOptions(worker.Options{DeadlockDetectionTimeout: testutil.DeadlockTimeout, Interceptors: []interceptor.WorkerInterceptor{tracer}})
	mb := newMailbox(env)
	def := feedback("event.id == 'merged'", 5)
	w := def.Stages[0].WaitEvent
	w.Now, w.Live = "${{ arrived.size() == 2 ? 'Waiting' : arrived[5].id }}", true
	mb.arrive(10*time.Minute, "7", comment("e1"))
	mb.arrive(20*time.Minute, "7", comment("e2"))
	mb.arrive(30*time.Minute, "7", comment("e3"))
	mb.arrive(time.Hour, "7", comment("merged"))
	_, err = run(t, env, def, nil)
	require.NoError(t, err)
	var fields []string
	for _, s := range spans.Ended() {
		for _, e := range s.Events() {
			if e.Name == "a text failed to evaluate and is left out" {
				fields = append(fields, s.Name()+" "+string(e.Attributes[0].Key)+"="+e.Attributes[0].Value.AsString())
			}
		}
	}
	failed := "RunWorkflow:" + engine.RunWorkflowName + " kworkflow.field=step feedback: waitEvent.now"
	require.Equal(t, []string{failed, failed}, fields)
}

// TestTheExamplesNowReadsMoreEventsThanARunHolds. 3,000 events of 20 KB are more than a run's history holds, and 100
// finished runs of one commit are more than a pull request has.
func TestTheExamplesNowReadsMoreEventsThanARunHolds(t *testing.T) {
	var now string
	for _, s := range example(t, "pull-request-feedback").Stages {
		if s.Name == "feedback" {
			now = s.WaitEvent.Now
		}
	}
	pad := map[string]any{}
	for i := range 300 {
		pad[fmt.Sprint("k", i)] = strings.Repeat("x", 60)
	}
	padded := func(ev map[string]any, part string) map[string]any {
		ev["data"].(map[string]any)[part].(map[string]any)["pad"] = pad
		return ev
	}
	for name, tt := range map[string]struct {
		n    int
		make func(i int) map[string]any
		want string
	}{
		"a push and its two checks, in turn": {3000, func(i int) map[string]any {
			switch sha := fmt.Sprint("s", i/3); i % 3 {
			case 0:
				return padded(pushed(fmt.Sprint("p", i), sha, i/3/60), "pull_request")
			case 1:
				return padded(checkRun(fmt.Sprint("l", i), "Lint", sha, "success"), "workflow_run")
			default:
				return padded(checkRun(fmt.Sprint("c", i), "CI", sha, "success"), "workflow_run")
			}
		}, ""},
		"runs of the newest commit": {100, func(i int) map[string]any {
			return padded(checkRun(fmt.Sprint("c", i), "CI", "s1", "success"), "workflow_run")
		}, "Waiting for a green Lint on the newest commit"},
	} {
		t.Run(name, func(t *testing.T) {
			arrived := make([]map[string]any, tt.n)
			for i := range arrived {
				arrived[i] = tt.make(i)
			}
			opened := pullRequestEvent("o", "pull_request.opened", map[string]any{"pull_request": map[string]any{"head": map[string]any{"sha": "s1"}}})
			got, err := expr.NewBudget(t.Context()).Value(now, map[string]any{
				expr.Arrived: arrived, "steps": map[string]any{"opened": map[string]any{"output": map[string]any{"event": opened}}},
			})
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}
