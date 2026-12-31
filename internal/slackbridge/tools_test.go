package slackbridge

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
)

func workPost(words string, tools ...chat.Tool) chat.Post {
	return chat.Post{Key: "work/t1/0", Run: stubRun, Parts: []chat.Part{
		{Line: []chat.Piece{{Text: "Write the fix", Bold: true}}, Small: true}, {Markdown: words, Quote: true}, {Tools: tools}}}
}

func blocksOf(p fakeslack.Post) []slack.Block { return p.Blocks.BlockSet }

// TestToolCallsStayHarmless has an agent name a tool and give an input that mention everyone, link and break a code span.
// Neither the text of the message nor a title reads as a mention, and the input is code in a rich text element.
func TestToolCallsStayHarmless(t *testing.T) {
	e, c, place := chatting(t)
	evil := "<!channel> <@UALICE> <https://evil.example|click> :white_check_mark: ```"
	post := workPost("Done <!here>.", chat.Tool{Name: evil, Input: evil, Mark: chat.Did}, chat.Tool{Name: "Bash", Input: "echo hi", Mark: chat.Working})
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: post}, nil).Outcome)
	sent := e.posted()
	require.Len(t, sent, 1)
	for _, text := range []string{sent[0].Text} {
		for _, mention := range []string{"<!channel>", "<@UALICE>", "<https://evil", "<!here>"} {
			require.NotContains(t, text, mention)
		}
	}
	var plan *slack.PlanBlock
	for _, b := range blocksOf(sent[0]) {
		if p, ok := b.(*slack.PlanBlock); ok {
			plan = p
		}
	}
	require.NotNil(t, plan)
	require.Len(t, plan.Tasks, 2)
	require.Equal(t, "Running Bash", plan.Title)
	require.Equal(t, slack.TaskCardStatusInProgress, plan.Tasks[1].Status)
	details := plan.Tasks[0].Details
	require.NotNil(t, details, "an input is code in a rich text element, where Slack reads no mention")
	element := details.Elements[0].(*slack.RichTextSection).Elements[0].(*slack.RichTextSectionTextElement)
	require.True(t, element.Style.Code)
	require.Equal(t, evil, element.Text)
}

// TestTheWorstPostIsOneMessage has the longest words and the most calls, with names and inputs as long as the thread
// allows. Only a post of one message changes, and a change keeps all of it.
func TestTheWorstPostIsOneMessage(t *testing.T) {
	e, c, place := chatting(t)
	var tools []chat.Tool
	for i := range 20 {
		tools = append(tools, chat.Tool{Name: strings.Repeat("N", 60), Input: strings.Repeat(fmt.Sprint(i%10), 150), Mark: chat.Did})
	}
	words := strings.Repeat("word ", 400)
	post := workPost(words, tools...)
	post.Parts[2].Before = 180
	out := c.Post(t.Context(), chat.PostCall{Place: place, Post: post}, nil)
	require.Equal(t, chat.Done, out.Outcome)
	require.Len(t, out.Messages, 1)
	require.Len(t, e.posted(), 1)
	planned := func(p fakeslack.Post) int {
		for _, b := range blocksOf(p) {
			if plan, ok := b.(*slack.PlanBlock); ok {
				return len(plan.Tasks)
			}
		}
		return 0
	}
	require.Equal(t, 20, planned(e.posted()[0]))
	require.LessOrEqual(t, utf8.RuneCountInString(e.posted()[0].Text), maxUpdate, "the text that goes with the blocks")
	post.Parts[2].Tools[0].Mark = chat.Failed
	require.Equal(t, chat.Done, c.Change(t.Context(), chat.ChangeCall{Place: place, Message: out.Messages[0], Post: post}).Outcome)
	require.Equal(t, 1, e.slack.Methods["chat.update"])
	require.Equal(t, 20, planned(e.posted()[0]), "a change keeps the calls")
}
