package thread

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// TestAPersonStopsARun asks first, and the end says who did it.
func TestAPersonStopsARun(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() { w.say(alice, "please stop") })
	w.then(func() {
		require.Equal(t, []string{askStop + "\n[Stop]"}, w.told(alice))
		for _, m := range w.Posts() {
			if m.To == alice.ID {
				w.click(m, alice, "Stop")
			}
		}
	})
	w.then(func() {
		require.Equal(t, []string{"<@UALICE> asked me to stop, so I'm stopping. " + keepsOn}, w.shown())
		w.say(bob, "stop")
	})
	w.then(func() {
		require.Equal(t, []string{"<@UALICE> asked me to stop, so I'm stopping. " + keepsOn}, w.told(bob))
		run := w.Run(stubRun)
		run.Status, run.Close, run.Stopping = string(statusCanceled), new(w.env.Now()), false
		w.show(run)
	})
	w.lives()
	require.Equal(t, "I've stopped, as <@UALICE> asked.", w.shown()[1])
}

// TestAStopAfterTheRunIsRead has the thread hear of the stop before a read shows it.
func TestAStopAfterTheRunIsRead(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() {
		e := w.Click(w.Posts()[0], alice, "Stop")
		run := w.Run(stubRun)
		run.Stopping = false
		w.SetRun(run)
		w.deliver(e)
	})
	w.then(func() { require.Contains(t, w.first(), "\nStopping.\n") })
	w.then(w.close)
	w.lives()
}

// TestTheRunShowsAClickFirst has the read of a run come before the click that it shows.
func TestTheRunShowsAClickFirst(t *testing.T) {
	asking := runs(issueToPR(), "approve_plan", clock(8, 0))
	asking.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	w := newWorld(t, asking)
	w.begins()
	w.then(func() {
		e := w.Click(w.post(taskKey+gateTask(1)), alice, "Reject")
		no := leaves(ends(asking, "approve_plan", engine.StatusRejected), new(w.env.Now()), statusCompleted, ir.Result{})
		no.Declined, no.Decisions = true, []engine.TaskDecision{{Task: gateTask(1), Step: "approve_plan", Outcome: engine.OutcomeRejected, Bridged: true}}
		w.show(no)
		w.env.RegisterDelayedCallback(func() { w.deliver(e) }, 4*time.Second)
	})
	w.lives()
	require.Equal(t, []string{"{b:Shall I go ahead?}\n~ <@UALICE> rejected.", "<@UALICE> said no to {b:Approve the plan}, so I've stopped."}, w.shown())
}

// TestALateClickNamesWhoDecided when the task's post already shows how it ended. The inbox took the click,
// so nobody hears that they were late, and only the first click counts.
func TestALateClickNamesWhoDecided(t *testing.T) {
	asking := runs(issueToPR(), "approve_plan", clock(8, 0))
	asking.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	w := newWorld(t, asking)
	w.begins()
	var first, again chat.Event
	w.then(func() {
		first, again = w.Click(w.post(taskKey+gateTask(1)), alice, "Approve"), w.Click(w.post(taskKey+gateTask(1)), bob, "Reject")
		approved := moves(asking, "approve_plan", "", "implement")
		approved.Tasks, approved.Decisions = nil, []engine.TaskDecision{{Task: gateTask(1), Step: "approve_plan", Outcome: engine.OutcomeApproved, Bridged: true}}
		w.show(approved)
	})
	w.then(func() {
		require.Contains(t, w.shown(), "{b:Shall I go ahead?}\n~ Approved.")
		w.deliver(first)
	})
	w.then(func() { w.deliver(first); w.deliver(again) })
	w.then(w.close)
	out := w.lives()
	require.Contains(t, w.shown(), "{b:Shall I go ahead?}\n~ <@UALICE> approved.")
	require.Empty(t, append(w.told(alice), w.told(bob)...))
	require.Len(t, out.Decided, 1)
}

// TestALateStop comes when the thread has told the end. It adds no post, and a status names who did it.
func TestALateStop(t *testing.T) {
	run := fixing()
	w := newWorld(t, run)
	stop := w.Click(w.Posts()[0], alice, "Stop")
	w.SetRun(leaves(run, clock(8, 0), string(statusCanceled), ir.Result{}))
	w.after(0, func() { w.deliver(stop); w.say(bob, "status") })
	w.env.ExecuteWorkflow(Workflow, Input{Place: w.place, Carried: &State{Run: stubRun, First: w.place.Thread, Rooted: true, Closed: *clock(8, 0), Told: map[string]bool{firstKey: true, closedKey: true}}})
	require.NoError(t, w.env.GetWorkflowError())
	require.Empty(t, w.shown())
	require.Equal(t, []string{"I've stopped, as <@UALICE> asked."}, w.told(bob))
	require.Empty(t, w.told(alice))
}

// TestAButtonIsForOneDecision takes the button away when its decision is over.
func TestAButtonIsForOneDecision(t *testing.T) {
	for name, tt := range map[string]struct {
		change func(*inbox.RunDetail)
		want   string
	}{
		"the run went on": {func(d *inbox.RunDetail) { *d = atWork() }, tooLate},
		"the next one":    {func(d *inbox.RunDetail) { d.Steps[1].Times = 2 }, tooLate},
		"the run is over": {func(d *inbox.RunDetail) { d.Status, d.Close = statusCompleted, clock(8, 5) }, "I kept your message back, and this is over now."},
		"a stop":          {func(d *inbox.RunDetail) { d.Stopping = true }, keptBack + " That decision is over now."},
	} {
		t.Run(name, func(t *testing.T) {
			w, _ := held(t, discussed())
			w.then(func() {
				run := discussed()
				tt.change(&run)
				w.show(run)
			})
			w.then(func() {
				require.Equal(t, "I can't see the plan itself.\n~ "+tt.want, w.shown()[0])
				if w.Run(stubRun).Close == nil {
					w.close()
				}
			})
			w.env.RegisterDelayedCallback(func() {}, w.now)
			w.lives()
		})
	}
}
