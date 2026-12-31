package fakeslack

import (
	"context"
	"testing"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"
)

// TestHistoryPagesAsSlackDoes pins what Slack answered to conversations.history in a channel of 10 messages with a
// limit of 3: newest first in each page, from the newest message back without oldest or with 0, and from the page
// nearest to oldest forward with it.
func TestHistoryPagesAsSlackDoes(t *testing.T) {
	f := New(t, []string{"channels:history"})
	t.Cleanup(f.Close)
	var all []string
	for range 10 {
		all = append(all, f.Add(Post{Channel: "C1", User: "U1", Text: "hi"}))
	}
	api := slack.New("xoxb-test", slack.OptionAPIURL(f.URL+"/api/"))
	read := func(oldest, cursor string) (ts []string, next string) {
		res, err := api.GetConversationHistoryContext(context.Background(), &slack.GetConversationHistoryParameters{ChannelID: "C1", Oldest: oldest, Cursor: cursor, Limit: 3})
		require.NoError(t, err)
		for _, m := range res.Messages {
			ts = append(ts, m.Timestamp)
		}
		if res.HasMore {
			next = res.ResponseMetaData.NextCursor
		}
		return ts, next
	}

	for _, oldest := range []string{"", "0"} {
		page, next := read(oldest, "")
		require.Equal(t, []string{all[9], all[8], all[7]}, page)
		page, _ = read(oldest, next)
		require.Equal(t, []string{all[6], all[5], all[4]}, page)
	}

	page, next := read("0.000001", "")
	require.Equal(t, []string{all[2], all[1], all[0]}, page)
	page, _ = read("0.000001", next)
	require.Equal(t, []string{all[5], all[4], all[3]}, page)

	page, _ = read(all[4], "")
	require.Equal(t, []string{all[7], all[6], all[5]}, page, "oldest leaves out the message of that time")
}
