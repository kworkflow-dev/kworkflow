package chat_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
)

func TestTheFakeIsABridge(t *testing.T) {
	chattest.Suite(t, func(*testing.T) chattest.Room {
		fake := chattest.New(time.Now)
		fake.Split(2)
		return fake
	})
}

// TestAPersonCannotMarkAMessage has one with the key of a post whose answer got lost. It isn't the post.
func TestAPersonCannotMarkAMessage(t *testing.T) {
	th := newThread(t)
	th.fake.Forge(th.asked.Message.ID, says("a").Key, "")
	th.fake.Fail("Post", chattest.Fault{Result: chat.Result{Outcome: chat.Uncertain, Reason: chat.NoAnswer}})
	first, unsure := th.try(th.client, says("a"), time.Time{})
	th.pass(first.Wait)
	_, _ = th.try(th.client, says("a"), unsure)
	require.Equal(t, []string{"a"}, th.shown())
}
