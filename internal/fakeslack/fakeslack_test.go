package fakeslack

import (
	"context"
	"testing"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"
)

// TestHistoryPagesAsSlackDoes pins what Slack answered to conversations.history in a channel of 10 messages with a
// limit of 3: newest first in each page, from the newest message back without oldest or with 0, and from the page
// nearest to oldest forward with it. latest ends the newest page, and inclusive keeps the message at latest.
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

	for inclusive, want := range map[bool][]string{true: {all[6], all[5], all[4]}, false: {all[5], all[4], all[3]}} {
		res, err := api.GetConversationHistoryContext(context.Background(), &slack.GetConversationHistoryParameters{ChannelID: "C1", Latest: all[6], Inclusive: inclusive, Limit: 3})
		require.NoError(t, err)
		var page []string
		for _, m := range res.Messages {
			page = append(page, m.Timestamp)
		}
		require.Equal(t, want, page, "latest, inclusive %v", inclusive)
	}
}

// TestCreateAsSlackDid pins what Slack answered to agents.conversations.create. Without an origin it makes a public
// channel. An origin that isn't a message is invalid_origin_link. The same session gives the same channel.
func TestCreateAsSlackDid(t *testing.T) {
	f := New(t, []string{"code_channels:manage", "channels:read"})
	t.Cleanup(f.Close)
	api := slack.New("xoxb-test", slack.OptionAPIURL(f.URL+"/api/"))
	bare, err := api.CreateAgentConversationContext(t.Context(), "bare", slack.CreateAgentConversationOptionSessionID("s1"))
	require.NoError(t, err)
	info, err := api.GetConversationInfoContext(t.Context(), &slack.GetConversationInfoInput{ChannelID: bare.ChannelID})
	require.NoError(t, err)
	require.True(t, info.IsChannel)
	require.False(t, info.IsPrivate)

	_, err = api.CreateAgentConversationContext(t.Context(), "lost", slack.CreateAgentConversationOptionSessionID("s2"),
		slack.CreateAgentConversationOptionOriginChannelID("C1"), slack.CreateAgentConversationOptionOriginMessageTimestamp("1.1"))
	require.ErrorContains(t, err, "invalid_origin_link")

	origin := f.Add(Post{Channel: "C1", User: "U1", Text: "hi", Bot: Human})
	made, err := api.CreateAgentConversationContext(t.Context(), "made", slack.CreateAgentConversationOptionSessionID("s3"),
		slack.CreateAgentConversationOptionOriginChannelID("C1"), slack.CreateAgentConversationOptionOriginMessageTimestamp(origin))
	require.NoError(t, err)
	again, err := api.CreateAgentConversationContext(t.Context(), "another name", slack.CreateAgentConversationOptionSessionID("s3"))
	require.NoError(t, err)
	require.Equal(t, made.ChannelID, again.ChannelID)
	require.NotEqual(t, bare.ChannelID, made.ChannelID)
}
