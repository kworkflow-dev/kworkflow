package engine_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/client"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// A click and a message race for an approval's task. Whichever ends it, the click is told the same: it counts when
// the task ended as its decision, and is refused with the reason when a message ended it.
func TestAClickThatLosesToAMessageIsRefused(t *testing.T) {
	c := dialTemporal(t)
	queue := testutil.Queue(t)
	defer c.startWorker(queue).Stop()
	won := map[string]int{}
	for i := range 36 {
		in := approvalTask(time.Hour)
		in.DiscussWith = "plan"
		id := fmt.Sprintf("%s/%d/h", queue, i)
		run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.HumanTaskWorkflowName, in)
		if err != nil {
			t.Fatal(err)
		}
		eventually(t, "the task", func() bool { return c.running(id) })
		clicked := c.respond(id, time.Now())
		time.Sleep(time.Duration(i%12) * 2 * time.Millisecond)
		if err := c.SignalWorkflow(t.Context(), id, run.GetRunID(), engine.RepliedSignal, engine.Message{From: "bob"}); err != nil {
			t.Logf("the signal came after the task closed: %v", err)
		}
		refused := <-clicked
		var d engine.Decision
		if err := run.Get(t.Context(), &d); err != nil {
			t.Fatal(err)
		}
		switch {
		case d.Replied && refused != nil && strings.Contains(refused.Error(), engine.MessageFirst):
			won["message"]++
		case !d.Replied && refused == nil && d.Responder == "alice":
			won["click"]++
		default:
			t.Errorf("round %d: the task ended %+v and the click got %v", i, d, refused)
		}
	}
	t.Logf("the click won %d rounds, the message %d", won["click"], won["message"])
	if won["click"] == 0 || won["message"] == 0 {
		t.Skipf("one side won every round, so nothing raced: %v", won)
	}
}
