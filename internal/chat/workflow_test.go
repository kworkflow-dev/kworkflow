package chat_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// postInOrder is the part of a thread's workflow that the contract leaves to it: one try for each
// activity, and all the waiting.
func postInOrder(ctx workflow.Context, place chat.Place, posts []chat.Post) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{ScheduleToCloseTimeout: time.Minute, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}})
	for _, p := range posts {
		var unsure time.Time
		for {
			call := chat.PostCall{SendBy: workflow.Now(ctx).Add(sendFor), Unsure: unsure, Place: place, Post: p}
			var out chat.Posted
			if err := workflow.ExecuteActivity(ctx, "post", call).Get(ctx, &out); err != nil {
				out.Outcome = chat.Uncertain
			}
			if out.Outcome == chat.Done {
				break
			}
			if out.Outcome == chat.Uncertain {
				unsure = call.SendBy
			}
			if err := workflow.Sleep(ctx, max(out.Wait, time.Second)); err != nil {
				return err
			}
		}
	}
	return nil
}

func TestAWorkflowPostsOnceAndInOrder(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := testutil.WorkflowEnv(&suite)
	fake := chattest.New(env.Now)
	place := fake.Say(channel, alice, "review 7").Place
	client := fake.Serve(t)
	fake.Lag(5 * time.Second)
	fake.Fail("Post", chattest.Fault{Lost: true}, chattest.Limited(time.Minute), chattest.Refused, chattest.Fault{Late: 20 * time.Second}, chattest.Fault{Lost: true})
	fake.Fail("ReadThread", chattest.Unreadable, chattest.Limited(time.Minute))
	died := false
	env.RegisterActivityWithOptions(func(ctx context.Context, call chat.PostCall) (chat.Posted, error) {
		out := client.Post(ctx, call)
		if out.Outcome == chat.Done && !died {
			died = true
			return chat.Posted{}, temporal.NewApplicationError("the worker died", "died")
		}
		return out, nil
	}, activity.RegisterOptions{Name: "post"})
	a, b, c := says("a"), says("b"), says("c")
	b.Key, c.Key = "news/2", "news/3"
	env.ExecuteWorkflow(postInOrder, place, []chat.Post{a, b, c})
	require.NoError(t, env.GetWorkflowError())
	th := &thread{T: t, fake: fake}
	require.Equal(t, []string{"a", "b", "c"}, th.shown())
}
