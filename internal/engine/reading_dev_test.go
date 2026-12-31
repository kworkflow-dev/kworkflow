package engine_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// again waits until the task id has a run other than first, which is open.
func (c liveTemporal) again(id, first string) {
	c.t.Helper()
	eventually(c.t, "the approval to open again", func() bool {
		d, err := c.DescribeWorkflow(c.t.Context(), id, "")
		return err == nil && d.WorkflowExecution.RunID != first && d.WorkflowCloseTime == nil
	})
}

func (c liveTemporal) runOf(id string) string {
	d, err := c.DescribeWorkflow(c.t.Context(), id, "")
	if err != nil {
		c.t.Fatal(err)
	}
	return d.WorkflowExecution.RunID
}

// A click and a message for the approval of a plan, in each order that can happen, on a dev server, with the worker
// dying after the message in some rounds. It runs each order once, in a fixed order, and doesn't race the two: it fails
// unless every case happened.
//   - The click is first: it counts, and the coder reads the plan that it saw.
//   - The message is first and the plan stays: the click on the closed task is refused, the approval opens again under
//     the same ID, and a click then counts.
//   - The message is first and the plan changes: the click on the old ID is refused for good, the approval opens under
//     a new ID, and the click on that one counts for the new plan.
func TestAClickAndAMessageAtAPlanOnTheDevServer(t *testing.T) {
	// Not parallel, because PurgeStickyWorkflowCache takes the runs of every test out of the cache.
	c := dialTemporal(t)
	seen := map[string]int{}
	for i, order := range []string{"click first", "message first, same plan", "message first, new plan", "click first", "message first, same plan", "message first, new plan"} {
		queue := fmt.Sprintf("%s-%d", testutil.Queue(t), i)
		changes, dies := order == "message first, new plan", i >= 3
		fake := fakea2a.New(func(n int) []fakea2a.Stage {
			switch {
			case n == 0:
				return []fakea2a.Stage{reply(`{"plan": "A"}`)}
			case n == 1 && changes:
				return []fakea2a.Stage{reply(`{"plan": "B"}`)}
			case n == 1:
				return []fakea2a.Stage{reply(`{"answer": "x"}`)}
			}
			return []fakea2a.Stage{reply("done")}
		})
		w := c.startWorkerFor(queue, fake)
		id := "run/" + queue
		run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: planDocument()})
		if err != nil {
			t.Fatal(err)
		}
		gate := func(visit int) string { return fmt.Sprintf("%s/s/ok/v%d/h", id, visit) }
		eventually(t, "the approval", func() bool { return c.running(gate(1)) })
		first := c.runOf(gate(1))
		want, visit := "A", 1
		switch order {
		case "click first":
			if err := <-c.respond(gate(1), time.Now()); err != nil {
				t.Fatalf("%s: the click was refused: %v", order, err)
			}
		default:
			if err := c.message(id, "m", "wait"); err != nil {
				t.Fatal(err)
			}
			// The message went first, because the approval's task is over before any click.
			eventually(t, "the task to end on the message", func() bool { return c.runOf(gate(1)) != first || !c.running(gate(1)) })
			if dies {
				w.Stop()
				worker.PurgeStickyWorkflowCache()
				w = c.startWorkerFor(queue, fake)
			}
			if changes {
				want, visit = "B", 2
				eventually(t, "the approval of the new plan", func() bool { return c.running(gate(2)) })
				if err := <-c.respond(gate(1), time.Now()); err == nil {
					t.Errorf("%s: a click on the old plan's approval counted", order)
				}
			} else {
				c.again(gate(1), first)
			}
			eventually(t, "the click to count", func() bool { return <-c.respond(gate(visit), time.Now()) == nil })
		}
		seen[order]++
		var res runResult
		if err := run.Get(t.Context(), &res); err != nil {
			t.Fatal(err)
		}
		if got := coderRead(fake); !slices.Equal(got, []string{want}) {
			t.Errorf("%s: the coder read %q, want %q", order, got, want)
		}
		c.replays(id)
		c.replays(gate(1))
		w.Stop()
		fake.Close()
	}
	if len(seen) != 3 {
		t.Errorf("only %v happened", seen)
	}
}

// A second message comes while the agent answers the first, at each moment from the start of its turn to past its end.
// Each message is read once and in order, and the approval opens again once, under the same task ID.
func TestASecondMessageWhileTheAgentAnswersOnTheDevServer(t *testing.T) {
	c := dialTemporal(t)
	for i := range 4 {
		queue := fmt.Sprintf("%s-%d", testutil.Queue(t), i)
		fake := fakea2a.New(func(n int) []fakea2a.Stage {
			switch n {
			case 0:
				return []fakea2a.Stage{reply(`{"plan": "A"}`)}
			case 1, 2:
				return []fakea2a.Stage{{State: working, Polls: 2}, reply(`{"answer": "x"}`)}
			}
			return []fakea2a.Stage{reply("done")}
		})
		w := c.startWorkerFor(queue, fake)
		id := "run/" + queue
		run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: planDocument()})
		if err != nil {
			t.Fatal(err)
		}
		gate := id + "/s/ok/v1/h"
		eventually(t, "the approval", func() bool { return c.running(gate) })
		first := c.runOf(gate)
		if err := c.message(id, "m1", "one"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Duration(i) * 900 * time.Millisecond)
		if err := c.message(id, "m2", "two"); err != nil {
			t.Fatal(err)
		}
		eventually(t, "both messages to be read", func() bool {
			var told []string
			for _, o := range fake.Opens() {
				told = append(told, texts(t, o)...)
			}
			return slices.Contains(told, "one") && slices.Contains(told, "two")
		})
		c.again(gate, first)
		eventually(t, "the click to count", func() bool { return <-c.respond(gate, time.Now()) == nil })
		var res runResult
		if err := run.Get(t.Context(), &res); err != nil {
			t.Fatal(err)
		}
		var read []string
		for _, o := range fake.Opens()[1:] {
			read = append(read, texts(t, o)...)
		}
		read = slices.DeleteFunc(read, func(s string) bool { return s != "one" && s != "two" })
		if !slices.Equal(read[:2], []string{"one", "two"}) {
			t.Errorf("round %d: the agent was told %q, want each message once, in order", i, read)
		}
		if got := coderRead(fake); !slices.Equal(got, []string{"A"}) {
			t.Errorf("round %d: the coder read %q", i, got)
		}
		if i == 0 {
			c.record(id, "workflow_run_reading_v1")
			c.record(gate, "human_task_reopened_v1")
		}
		c.replays(id)
		w.Stop()
		fake.Close()
	}
}
