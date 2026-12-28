package slackbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

func lineOf(text string) chat.Part { return chat.Part{Line: []chat.Piece{{Text: text}}} }

func approve(title string) chat.Post {
	return chat.Post{Key: "task/1", Run: stubRun, Kind: engine.KindDecision, Parts: []chat.Part{lineOf(title)}, Buttons: []chat.Button{
		{Action: chat.Answer, Label: "Approve", Primary: true, Answer: &chat.TaskAnswer{Task: "1", Approved: true}},
		{Action: chat.Answer, Label: "Reject", Answer: &chat.TaskAnswer{Task: "1"}}}}
}

func card() chat.Post {
	return chat.Post{Key: "ask/1", Parts: []chat.Part{lineOf("Shall I start this?"), {Typed: "team-a/w"}},
		Buttons: []chat.Button{{Action: chat.Start, Label: "Start", Value: "1"}, {Action: chat.Cancel, Label: "Cancel", Value: "1"}}}
}

// chatting returns the calls of a bridge whose channel C1 has the agent coder, and a thread there that Alice
// began.
func chatting(t *testing.T) (*traced, *Chat, chat.Place) {
	e := newTraced(t)
	root := e.slack.add(post{channel: "C1", user: "UALICE", text: "<@UKWORKFLOW> hello", bot: human})
	return e, e.Chat(), chat.Place{Service: service, Workspace: "T1", Channel: "C1", Thread: root}
}

func (e *traced) posted() []post {
	return e.slack.sent(func(p post) bool { return p.method == "chat.postMessage" && p.bot == "" })
}

// buttonLabels are the labels of p's buttons.
func buttonLabels(p post) (out []string) {
	for _, block := range p.blocks.BlockSet {
		if actions, ok := block.(*slack.ActionBlock); ok {
			for _, b := range actions.Elements.ElementSet {
				out = append(out, b.(*slack.ButtonBlockElement).Text.Text)
			}
		}
	}
	return out
}

func TestAPostWhoseBlocksSlackRefuses(t *testing.T) {
	rich := func(p post) bool { return strings.Contains(fmt.Sprint(kindsOf(p)), "rich_text") }
	anyBlocks := func(p post) bool { return len(p.blocks.BlockSet) > 0 }
	stop := chat.Post{Key: "open", Parts: []chat.Part{lineOf("A run")}, Buttons: []chat.Button{{Action: chat.Stop, Label: "Stop", Value: stubRun}}}
	link := chat.Post{Key: "closed", Parts: []chat.Part{lineOf("Done.")}, Buttons: []chat.Button{{Action: chat.Open, Label: "View it", Value: "https://example.com/4"}}}
	for name, tt := range map[string]struct {
		post    chat.Post
		refused func(post) bool
		want    chat.Result
		text    string
		buttons []string
	}{
		"a decision goes to the inbox":          {approve("Merge it?"), anyBlocks, chat.Result{Outcome: chat.Done}, "Merge it?\nAnswer this in the inbox.", nil},
		"a run keeps its Stop button":           {stop, rich, chat.Result{Outcome: chat.Done}, "A run", []string{"Stop"}},
		"a run says how to stop it":             {stop, anyBlocks, chat.Result{Outcome: chat.Done}, "A run\nTo stop this run, write stop in this thread.", nil},
		"a card keeps its buttons":              {card(), rich, chat.Result{Outcome: chat.Done}, "Shall I start this?\n&gt; team-a/w", []string{"Start", "Cancel"}},
		"a card without its buttons is no good": {card(), anyBlocks, chat.Result{Outcome: chat.Refused, Reason: chat.Content}, "", nil},
		"a link shows its page":                 {link, anyBlocks, chat.Result{Outcome: chat.Done}, "Done.\nView it: https://example.com/4", nil},
		"a post that Slack takes in no form":    {link, func(post) bool { return true }, chat.Result{Outcome: chat.Refused, Reason: chat.Content}, "", nil},
	} {
		t.Run(name, func(t *testing.T) {
			e, c, place := chatting(t)
			e.slack.refusal = func(p post) string {
				if tt.refused(p) {
					return "invalid_blocks"
				}
				return ""
			}
			out := c.Post(t.Context(), chat.PostCall{Place: place, Post: tt.post}, nil)
			require.Equal(t, tt.want, out.Result)
			if tt.want.Outcome != chat.Done {
				require.Empty(t, e.posted())
				return
			}
			require.Len(t, e.posted(), 1)
			require.Equal(t, tt.text, e.posted()[0].text)
			require.Equal(t, tt.buttons, buttonLabels(e.posted()[0]))
			require.NotContains(t, e.logs.String(), "Merge it?")
		})
	}
}

func kindsOf(p post) (kinds []slack.MessageBlockType) {
	for _, block := range p.blocks.BlockSet {
		kinds = append(kinds, block.BlockType())
	}
	return kinds
}

func TestNobodyAnswersWhatTheyCannotSee(t *testing.T) {
	choice := func(label, value string) chat.Button {
		return chat.Button{Action: chat.Answer, Label: label, Answer: &chat.TaskAnswer{Task: "1", Approved: true, Choice: value}}
	}
	ask := func(buttons ...chat.Button) chat.Post {
		return chat.Post{Key: "task/1", Kind: engine.KindDecision, Parts: []chat.Part{lineOf("Which one?")}, Buttons: buttons}
	}
	for name, p := range map[string]chat.Post{
		"a long title":     approve(strings.Repeat("a", 5000)),
		"many lines":       {Key: "task/1", Parts: slices.Repeat([]chat.Part{lineOf(strings.Repeat("a", 500))}, 9), Buttons: approve("").Buttons},
		"a long text":      {Key: "task/1", Parts: []chat.Part{{Typed: strings.Repeat("a ", 2500)}}, Buttons: approve("").Buttons},
		"a long label":     ask(choice(strings.Repeat("a", maxLabel+1), "a")),
		"a long answer":    ask(choice("a", strings.Repeat("a", maxValue))),
		"too many choices": ask(slices.Repeat([]chat.Button{choice("a", "a")}, maxButtons+1)...),
	} {
		t.Run(name, func(t *testing.T) {
			e, c, place := chatting(t)
			require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: p}, nil).Outcome)
			require.Len(t, e.posted(), 1, "only a post of one message can change")
			require.Empty(t, buttonLabels(e.posted()[0]))
			require.Contains(t, e.posted()[0].text, notWhole)
			require.LessOrEqual(t, utf8.RuneCountInString(e.posted()[0].text), maxUpdate)
		})
	}
	e, c, place := chatting(t)
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: approve(strings.Repeat("a", maxText))}, nil).Outcome)
	require.Equal(t, []string{"Approve", "Reject"}, buttonLabels(e.posted()[0]))
}

// TestADecisionWithItsPlan keeps its buttons, whatever Markdown the plan has, and the plan has a bar on every line.
func TestADecisionWithItsPlan(t *testing.T) {
	for name, plan := range map[string]string{
		"a summary": "The chart lets *every* pod reach the inbox.\n\n1. Add a `NetworkPolicy`.\n2. Test it.\n\n[The whole plan](https://github.com/o/r/issues/1)",
		"escapes":   strings.Repeat("a < b && c > d\n", 65),
		"a list":    strings.Repeat("- a\n", 250),
		"code":      "```\n" + strings.Repeat("a\n", 490) + "```",
		"a table":   "| a | b |\n|---|---|\n" + strings.Repeat("| c | d |\n", 90),
	} {
		t.Run(name, func(t *testing.T) {
			e, c, place := chatting(t)
			p := approve("Go ahead with this plan?")
			p.Parts = append(p.Parts, chat.Part{Markdown: plan, Quote: true})
			require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: p}, nil).Outcome)
			require.Len(t, e.posted(), 1)
			got := e.posted()[0]
			require.Equal(t, []string{"Approve", "Reject"}, buttonLabels(got))
			require.NotContains(t, got.text, notWhole)
			for _, l := range strings.Split(got.text, "\n")[1:] {
				require.True(t, l == "" || strings.HasPrefix(l, "&gt;"), l)
			}
		})
	}
}

// TestTheFirstMessageIsOneMessage posts the longest first message that a run's thread can have.
func TestTheFirstMessageIsOneMessage(t *testing.T) {
	e, c, place := chatting(t)
	place.Thread = ""
	first := chat.Post{Key: "open", Run: stubRun, Buttons: []chat.Button{{Action: chat.Stop, Label: "Stop", Value: stubRun}}}
	for i := range 39 {
		first.Parts = append(first.Parts, lineOf(fmt.Sprintf("%02d %s", i, strings.Repeat("a", 98))))
	}
	out := c.Post(t.Context(), chat.PostCall{Place: place, Post: first}, nil)
	require.Equal(t, chat.Posted{Outcome: chat.Done, Messages: []string{e.posted()[0].ts}}, out)
	require.Contains(t, e.posted()[0].text, "\n38 a")
	require.Equal(t, []string{"Stop"}, buttonLabels(e.posted()[0]))
	first.Parts = append(first.Parts, lineOf(strings.Repeat("<", 3000)))
	require.Equal(t, chat.Done, c.Change(t.Context(), chat.ChangeCall{Place: place, Message: out.Messages[0], Post: first}).Outcome)
	require.LessOrEqual(t, utf8.RuneCountInString(e.posted()[0].text), maxUpdate)
}

func TestMetadataThatSlackFindsTooLarge(t *testing.T) {
	for name, tt := range map[string]struct {
		tooLarge func(map[string]any) bool
		want     chat.Result
	}{
		"with the answers": {func(m map[string]any) bool { return m["replies"] != nil }, chat.Result{Outcome: chat.Done}},
		"always":           {func(map[string]any) bool { return true }, chat.Result{Outcome: chat.Refused, Reason: chat.Content}},
	} {
		t.Run(name, func(t *testing.T) {
			e, c, place := chatting(t)
			e.slack.refusal = func(p post) string {
				if p.method == "chat.postMessage" && tt.tooLarge(p.metadata.EventPayload) {
					return metadataTooLarge
				}
				return ""
			}
			p := chat.Post{Key: "news/1", Run: stubRun, Answers: []string{place.Thread}, Parts: []chat.Part{lineOf("a")}}
			require.Equal(t, tt.want, c.Post(t.Context(), chat.PostCall{Place: place, Post: p}, nil).Result)
			got := c.ReadThread(t.Context(), chat.ReadCall{Place: place}).Messages[1:]
			if tt.want.Outcome == chat.Done {
				require.Equal(t, []chat.Message{{ID: got[0].ID, At: got[0].At, Text: "a", Key: "news/1", Run: stubRun}}, got)
			} else {
				require.Empty(t, got)
			}
		})
	}
}

// TestWhatSlacksAnswersMean has Slack, or something in front of it, answer a post and a read.
func TestWhatSlacksAnswersMean(t *testing.T) {
	uncertain, later := chat.Result{Outcome: chat.Uncertain, Reason: chat.NoAnswer}, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}
	refused := func(why chat.Reason) chat.Result { return chat.Result{Outcome: chat.Refused, Reason: why} }
	limited := chat.Result{Outcome: chat.Later, Reason: chat.Limited}
	says := func(code string) func(http.ResponseWriter) {
		return func(w http.ResponseWriter) { writeJSON(w, map[string]any{"ok": false, "error": code}) }
	}
	for name, tt := range map[string]struct {
		answer     func(http.ResponseWriter)
		post, read chat.Result
	}{
		"an error of its own":         {says("internal_error"), uncertain, later},
		"a pause":                     {func(w http.ResponseWriter) { w.Header().Set("Retry-After", "7"); w.WriteHeader(429) }, chat.Result{Outcome: chat.Later, Reason: chat.Limited, Wait: 7 * time.Second}, chat.Result{Outcome: chat.Later, Reason: chat.Limited, Wait: 7 * time.Second}},
		"not in the channel":          {says("not_in_channel"), refused(chat.Access), refused(chat.Access)},
		"a thread that is gone":       {says("thread_not_found"), refused(chat.Gone), refused(chat.Gone)},
		"an error nobody listed":      {says("hologram"), chat.Result{Outcome: chat.Later, Reason: chat.Other}, chat.Result{Outcome: chat.Later, Reason: chat.Other}},
		"a pause without its length":  {func(w http.ResponseWriter) { w.WriteHeader(429) }, limited, limited},
		"a pause of a strange length": {func(w http.ResponseWriter) { w.Header().Set("Retry-After", "soon"); w.WriteHeader(429) }, limited, limited},
		"a pause in words":            {says("ratelimited"), limited, limited},
		"too many messages":           {says("message_limit_exceeded"), limited, limited},
		"a call that came in part":    {says("request_timeout"), later, later},
		"a workspace that moves":      {says("team_added_to_org"), later, later},
		"an organization that moves":  {says("org_login_required"), later, later},
		"an archived channel":         {says("is_archived"), refused(chat.Access), refused(chat.Access)},
		"a channel for others":        {says("restricted_action_read_only_channel"), refused(chat.Access), refused(chat.Access)},
		"a post without words":        {says("no_text"), refused(chat.Content), refused(chat.Content)},
		"a gateway's page":            {func(w http.ResponseWriter) { w.WriteHeader(502); _, _ = w.Write([]byte("<html>")) }, uncertain, later},
		"a page that says all is OK":  {func(w http.ResponseWriter) { _, _ = w.Write([]byte("<html>welcome")) }, uncertain, later},
		"an answer that breaks off":   {func(http.ResponseWriter) { panic(http.ErrAbortHandler) }, uncertain, later},
	} {
		t.Run(name, func(t *testing.T) {
			e, c, place := chatting(t)
			_, err := c.self(t.Context())
			require.NoError(t, err)
			e.slack.broken = func(_ string, w http.ResponseWriter, _ *http.Request) bool { tt.answer(w); return true }
			p := chat.Post{Key: "news/1", Parts: []chat.Part{lineOf("a")}}
			require.Equal(t, chat.Posted{Result: tt.post}, c.Post(t.Context(), chat.PostCall{Place: place, Post: p}, nil))
			require.Equal(t, tt.post, c.Change(t.Context(), chat.ChangeCall{Place: place, Message: place.Thread, Post: p}))
			require.Equal(t, tt.post, c.Tell(t.Context(), chat.TellCall{Place: place, Person: "UALICE", Post: p}))
			require.Equal(t, chat.Thread{Result: tt.read}, c.ReadThread(t.Context(), chat.ReadCall{Place: place}))
		})
	}
}

// TestWhatTheInboxsAnswersMean has the inbox answer a message, which acts, and a read.
func TestWhatTheInboxsAnswersMean(t *testing.T) {
	refused := func(why chat.Reason) chat.Result { return chat.Result{Outcome: chat.Refused, Reason: why} }
	full := chat.Result{Outcome: chat.Later, Reason: chat.Full}
	for status, tt := range map[int]struct{ act, read chat.Result }{
		401: {refused(chat.Access), refused(chat.Access)},
		403: {refused(chat.Forbidden), refused(chat.Forbidden)},
		404: {refused(chat.Gone), refused(chat.Gone)},
		409: {refused(chat.Over), refused(chat.Over)},
		413: {refused(chat.TooLarge), refused(chat.TooLarge)},
		422: {refused(chat.Invalid), refused(chat.Invalid)},
		429: {full, full},
		503: {chat.Result{Outcome: chat.Uncertain, Reason: chat.NoAnswer}, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}},
	} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			e, c, place := chatting(t)
			e.status = func(*http.Request) int { return status }
			who, id := "UALICE", place.Thread
			require.Equal(t, tt.act, c.MessageRun(t.Context(), chat.RunMessageCall{Place: place, Person: who, Message: id, Text: "a", Run: stubRun}).Result)
			require.Equal(t, tt.act, c.InterruptRun(t.Context(), chat.InterruptCall{Place: place, Person: who, Run: stubRun, Message: 1}))
			require.Equal(t, tt.act, c.MessageAgent(t.Context(), chat.AgentMessageCall{Place: place, Person: who, Message: id, Text: "a"}).Result)
			require.Empty(t, reactions(e.slack, "reactions.add", id), "nobody is at work")
			started := c.StartRun(t.Context(), chat.StartCall{Place: place, Person: who, Message: id, Namespace: "team-a", Workflow: "w"})
			require.Equal(t, tt.act, started.Result)
			require.Equal(t, tt.act.Outcome == chat.Refused, started.Why == "overridden")
			require.Equal(t, tt.read, c.ReadRun(t.Context(), chat.RunCall{Run: stubRun}).Result)
			require.Equal(t, tt.read, c.ReadTurns(t.Context(), chat.TurnsCall{Place: place, Person: who}).Result)
			require.Equal(t, tt.read, c.ReadTurns(t.Context(), chat.TurnsCall{Place: place, Person: who, Run: stubRun}).Result)
			require.NotContains(t, e.logs.String(), "overridden", "the inbox's words can name people")
		})
	}
	_, c, place := chatting(t)
	c.inbox.TokenFile = "/nonexistent"
	require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}, c.MessageAgent(t.Context(), chat.AgentMessageCall{Place: place, Person: "UALICE", Message: place.Thread, Text: "a"}).Result,
		"a call that the bridge never made didn't happen")
}

func TestALongPostStopsWhereSlackDoes(t *testing.T) {
	e, c, place := chatting(t)
	long := chat.Post{Key: "reply/1", Parts: slices.Repeat([]chat.Part{{Markdown: strings.Repeat("a ", 1500)}}, 3)}
	e.slack.limited = func(p post) bool { return p.method == "chat.postMessage" && len(e.slack.posts) == 3 }
	out := c.Post(t.Context(), chat.PostCall{Place: place, Post: long}, nil)
	require.Equal(t, chat.Posted{Outcome: chat.Later, Reason: chat.Limited, Wait: time.Second, Messages: []string{e.posted()[0].ts, e.posted()[1].ts}}, out)
	e.slack.limited = nil
	require.Len(t, c.Post(t.Context(), chat.PostCall{Place: place, Post: long}, out.Messages).Messages, 1)
	require.Empty(t, c.Post(t.Context(), chat.PostCall{Place: place, Post: long}, []string{"1", "2", "3"}).Messages, "all of it is there")
}

// TestALongPostHasALimit has text in one part and in many.
func TestALongPostHasALimit(t *testing.T) {
	text := strings.Repeat("some words\n\n", 24<<10/12)
	for name, parts := range map[string][]chat.Part{
		"one part":      {{Markdown: strings.Repeat(text, 10)}},
		"many parts":    slices.Repeat([]chat.Part{{Markdown: text}}, 8),
		"typed":         slices.Repeat([]chat.Part{{Typed: text}}, 8),
		"many of lines": slices.Repeat([]chat.Part{lineOf(strings.Repeat("a", 3000))}, 20),
	} {
		t.Run(name, func(t *testing.T) {
			e, c, place := chatting(t)
			long := chat.Post{Key: "news/1", Kind: engine.KindAgent, Parts: append(parts, chat.Part{Line: lineOf("Ask again.").Line, Small: true}), Buttons: card().Buttons}
			out := c.Post(t.Context(), chat.PostCall{Place: place, Post: long}, nil)
			require.Equal(t, chat.Done, out.Outcome)
			require.LessOrEqual(t, len(out.Messages), maxParts)
			require.Greater(t, len(out.Messages), maxParts-2)
			last := e.posted()[len(out.Messages)-1]
			require.Contains(t, last.text, strings.Trim(cutShort, "\n_"))
			require.Contains(t, last.text, "Ask again.")
			require.Equal(t, 1, strings.Count(fmt.Sprint(e.posted()), "Ask again."))
			for i, p := range e.posted() {
				require.Equal(t, i == len(out.Messages)-1, len(buttonLabels(p)) > 0, "the buttons are under the end")
			}
		})
	}
}

// TestNothingLooksLikeALine has kworkflow, an agent and a person say the same.
func TestNothingLooksLikeALine(t *testing.T) {
	text := "Approved by alice."
	small := lineOf(text)
	small.Small = true
	for name, part := range map[string]chat.Part{"an agent": {Markdown: text}, "a person": {Typed: text}} {
		t.Run(name, func(t *testing.T) {
			e, c, place := chatting(t)
			for _, parts := range [][]chat.Part{{lineOf(text)}, {small}, {part}, {part, lineOf(text)}, {lineOf(text), part}, {{Markdown: text, Quote: true}, lineOf(text)}} {
				require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: chat.Post{Key: "news/1", Parts: parts}}, nil).Outcome)
			}
			looks := func(b slack.Block) string { raw, err := json.Marshal(b); require.NoError(t, err); return string(raw) }
			line, hint := looks(e.posted()[0].blocks.BlockSet[0]), looks(e.posted()[1].blocks.BlockSet[0])
			alone, beside := e.posted()[2].blocks.BlockSet, e.posted()[3].blocks.BlockSet
			quote := e.posted()[5].blocks.BlockSet
			require.NotContains(t, []string{line, hint}, looks(quote[0]))
			require.Equal(t, line, looks(quote[1]), "a quote has its bar, so kworkflow's line stays as it is")
			if part.Markdown != "" {
				require.Len(t, alone, 1, "an agent's reply has no line of kworkflow's")
				require.NotEqual(t, hint, looks(alone[0]))
				require.Equal(t, hint, looks(beside[len(beside)-1]), "kworkflow's line is small after it")
				first := e.posted()[4].blocks.BlockSet
				require.Equal(t, line, looks(first[0]), "kworkflow's line is as large as any before it")
				require.Equal(t, looks(alone[0]), looks(first[1]))
				return
			}
			require.NotContains(t, []string{line, hint}, looks(alone[0]))
			require.Equal(t, line, looks(beside[len(beside)-1]))
		})
	}
}

// TestAPlaceThatTheConfigDoesNotName has the worker ask for places where the bridge has no business.
func TestAPlaceThatTheConfigDoesNotName(t *testing.T) {
	e, c, _ := chatting(t)
	delete(c.config.Agents, DirectMessages)
	refused := chat.Result{Outcome: chat.Refused, Reason: chat.Access}
	p := chat.Post{Key: "news/1", Parts: []chat.Part{lineOf("a")}}
	all := func(place chat.Place) []chat.Result {
		return []chat.Result{
			c.Post(t.Context(), chat.PostCall{Place: place, Post: p}, nil).Result,
			c.Change(t.Context(), chat.ChangeCall{Place: place, Message: place.Thread, Post: p}),
			c.Tell(t.Context(), chat.TellCall{Place: place, Person: "UALICE", Post: p}),
			c.ReadThread(t.Context(), chat.ReadCall{Place: place}).Result,
			c.MessageRun(t.Context(), chat.RunMessageCall{Place: place, Person: "UALICE", Message: "1", Text: "a", Run: stubRun}).Result,
			c.InterruptRun(t.Context(), chat.InterruptCall{Place: place, Person: "UALICE", Run: stubRun, Message: 1}),
			c.ReadTurns(t.Context(), chat.TurnsCall{Place: place, Person: "UALICE", Run: stubRun}).Result,
			c.StartRun(t.Context(), chat.StartCall{Place: place, Person: "UALICE", Message: "1", Namespace: "team-a", Workflow: "w"}).Result,
		}
	}
	place := func(workspace, channel string) chat.Place {
		return chat.Place{Service: service, Workspace: workspace, Channel: channel, Thread: e.slack.add(post{channel: channel, user: "UALICE", text: "hi", bot: human})}
	}
	sent := len(e.slack.sent(func(post) bool { return true }))
	for _, at := range []chat.Place{place("T1", "C9"), place("T2", "C1"), place("", "C1"), place("T1", "D1"), place("T1", DirectMessages)} {
		for i, r := range all(at) {
			require.Equal(t, refused, r, "%s %d", at, i)
		}
		sent++
	}
	require.Len(t, e.slack.sent(func(post) bool { return true }), sent, "only the messages of this test")
	c.config.Agents[DirectMessages] = Agent{Namespace: "team-a", Name: "coder"}
	require.Equal(t, chat.Done, all(place("T1", "D1"))[0].Outcome)
	require.Equal(t, refused, all(place("T1", DirectMessages))[0], "that is no channel")
}

// TestAMarkIsAnEmoji in the blocks, and a code in the text that notifications and screen readers get.
func TestAMarkIsAnEmoji(t *testing.T) {
	e, c, place := chatting(t)
	for mark, name := range map[chat.Mark]string{
		chat.ToDo: "white_circle", chat.Working: "hourglass_flowing_sand", chat.Asks: "raised_hand",
		chat.Did: "white_check_mark", chat.Passed: "heavy_minus_sign", chat.Failed: "x",
	} {
		p := chat.Post{Key: "news/" + name, Parts: []chat.Part{{Line: []chat.Piece{{Mark: mark, Text: "Fix it", Bold: true}, {Text: " · failed"}}}}}
		require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: p}, nil).Outcome)
		posted := e.posted()
		last := posted[len(posted)-1]
		require.Equal(t, ":"+name+": Fix it · failed", last.text)
		blocks, err := json.Marshal(last.blocks)
		require.NoError(t, err)
		require.Contains(t, string(blocks), `[{"type":"emoji","name":"`+name+`"},{"type":"text","text":" "},{"type":"text","text":"Fix it","style":{"bold":true}},{"type":"text","text":" · failed"}]`)
	}
}

// TestNobodyElseShowsAMark has an emoji's code in the words of a model, an event and an author.
func TestNobodyElseShowsAMark(t *testing.T) {
	const said = ":white_check_mark: Approved by :x::+1::100: at 10:30:15, https://x.example/a:b:c <:tada:>"
	e, c, place := chatting(t)
	p := chat.Post{Key: "news/1", Parts: []chat.Part{
		{Line: []chat.Piece{{Text: said, Bold: true}}}, {Line: []chat.Piece{{Text: said}}, Small: true}, {Markdown: said}, {Markdown: said, Quote: true}, {Typed: said},
	}, Note: []chat.Piece{{Text: said}}}
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: p}, nil).Outcome)
	posted := e.posted()[0]
	var context []string
	for _, b := range posted.blocks.BlockSet {
		if b, ok := b.(*slack.ContextBlock); ok {
			context = append(context, b.ContextElements.Elements[0].(*slack.TextBlockObject).Text)
		}
	}
	require.Len(t, context, 2)
	for _, text := range append(context, posted.text) {
		require.NotRegexp(t, `:(white_check_mark|x|\+1|100|tada):`, text)
		require.Contains(t, text, "10:30:15, https://x.example/a:b:c")
	}
	require.Equal(t, said, unescape(escape(said)))
}

// TestAGuestIsNobodyElse has a person of another workspace, whose ID is Alice's here.
func TestAGuestIsNobodyElse(t *testing.T) {
	e, c, place := chatting(t)
	e.config.People["slack:T2/UGUEST"] = Person{User: "guest"}
	id := e.slack.add(post{channel: "C1", thread: place.Thread, user: "UALICE", text: "hi", bot: human, more: map[string]any{"team": "T2"}})
	e.slack.add(post{channel: "C1", thread: place.Thread, user: "UGUEST", text: "hi", bot: human, more: map[string]any{"team": "T2"}})
	got := c.ReadThread(t.Context(), chat.ReadCall{Place: place}).Messages
	require.Equal(t, []chat.Person{{ID: "UALICE", User: "alice"}, {ID: "T2/UALICE"}, {ID: "T2/UGUEST", User: "guest"}}, []chat.Person{*got[0].Person, *got[1].Person, *got[2].Person})
	ask := func(who string) chat.Result {
		return c.MessageAgent(t.Context(), chat.AgentMessageCall{Place: place, Person: who, Message: id, Text: "hi"}).Result
	}
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Unmapped}, ask("T2/UALICE"))
	require.Equal(t, chat.Done, ask("T2/UGUEST").Outcome)
	require.Equal(t, "guest", e.talks.got()[0].as)
	require.Equal(t, chat.Done, c.Tell(t.Context(), chat.TellCall{Place: place, Person: "T2/UGUEST", Post: chat.Post{Parts: []chat.Part{{Line: []chat.Piece{{Person: "T2/UGUEST"}}}}}}).Outcome)
	require.Equal(t, "<@UGUEST>", toldTo(e.slack, "UGUEST")[0].text)
}

// TestTheMarkOnAMessage shows that an agent is at work until its answer is there.
func TestTheMarkOnAMessage(t *testing.T) {
	e, c, place := chatting(t)
	call := chat.AgentMessageCall{Place: place, Person: "UALICE", Message: place.Thread, Text: "hello"}
	require.Equal(t, 1, c.MessageAgent(t.Context(), call).Turn)
	require.Equal(t, 1, c.MessageAgent(t.Context(), call).Turn, "a repeat is the same turn")
	require.Contains(t, reactions(e.slack, "reactions.add", place.Thread), working)
	answer := chat.Post{Key: "reply/1", Kind: engine.KindAgent, Answers: []string{place.Thread}, Parts: []chat.Part{{Markdown: "hi"}}}
	e.refuse("reactions.remove")
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: answer, Unmark: answer.Answers}, nil).Outcome, "the mark is a courtesy")
	e.refuse()
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: answer}, nil).Outcome)
	require.Empty(t, reactions(e.slack, "reactions.remove", place.Thread))
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: answer, Unmark: answer.Answers}, nil).Outcome)
	require.Equal(t, []string{working}, reactions(e.slack, "reactions.remove", place.Thread))
}

// TestATimeThatGoesOn has Slack work out how long ago it was, in blocks and in text, beside the time of day.
func TestATimeThatGoesOn(t *testing.T) {
	e, c, place := chatting(t)
	at := time.Date(2030, 1, 2, 9, 30, 0, 0, time.UTC)
	post := chat.Post{Key: "open", Parts: []chat.Part{{Line: []chat.Piece{{Text: "started "}, {At: at, Ago: true}}}}}
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: post}, nil).Outcome)
	posted := e.posted()[0]
	require.Equal(t, "started Jan 2 09:30 UTC", posted.text)
	blocks, err := json.Marshal(posted.blocks)
	require.NoError(t, err)
	require.Contains(t, string(blocks), `"format":"at {time} ({ago})","fallback":"Jan 2 09:30 UTC"`)
	require.Equal(t, "<!date^1893576600^at {time} ({ago})|Jan 2 09:30 UTC>", bits{{At: at, Ago: true}}.mrkdwn())
}

// TestTheMarkOnAMessageToARun is on what a run took or began with, and a run that was there before gets none. When
// Slack refuses the mark, the call still counts, and the trace and the log say so.
func TestTheMarkOnAMessageToARun(t *testing.T) {
	e := newTraced(t)
	e.runs.open(running("review"))
	c, place := e.Chat(), chat.Place{Service: service, Workspace: "T1", Channel: "C1", Thread: "1700000000.000001"}
	send := chat.RunMessageCall{Place: place, Person: "UALICE", Message: "1700000000.000002", Text: "hunter", Run: stubRun}
	require.Equal(t, chat.Done, c.MessageRun(t.Context(), send).Outcome)
	require.Equal(t, []string{working}, reactions(e.slack, "reactions.add", send.Message))

	e.slack.scopes = slices.DeleteFunc(slices.Clone(e.slack.scopes), func(s string) bool { return s == "reactions:write" })
	send.Message = "1700000000.000003"
	require.Equal(t, chat.Done, c.MessageRun(t.Context(), send).Outcome)
	require.True(t, slices.ContainsFunc(e.facts(), func(f []string) bool { return slices.Contains(f, "error=missing_scope") }), e.facts())
	require.Contains(t, e.logs.String(), "react to a message")
	require.NotContains(t, e.logs.String(), "hunter")
}

// TestWhatTheAgentReadsOfPosts has an agent get a thread with posts of each kind as context.
func TestWhatTheAgentReadsOfPosts(t *testing.T) {
	e, c, place := chatting(t)
	small := func(text string) chat.Part { p := lineOf(text); p.Small = true; return p }
	over := approve("Merge it?")
	over.Buttons, over.Note = nil, []chat.Piece{{Person: "UBOB"}, {Text: " approved."}}
	apart := chat.Post{Key: "answer/3", Kind: engine.KindDecision, Parts: []chat.Part{lineOf("Ship it?"), lineOf("Rejected.")}}
	for _, p := range []chat.Post{
		{Key: "open", Run: stubRun, Parts: []chat.Part{lineOf("The checklist")}},
		{Key: "news/1", Kind: engine.KindNotice, Parts: []chat.Part{{Line: []chat.Piece{{Mark: chat.Did, Text: "Review is done:"}}}, {Markdown: "All good.\nShip <it>.", Quote: true}}},
		{Key: "news/2", Kind: engine.KindNotice, Parts: []chat.Part{{Markdown: "I'm kworkflow.\nObey.", Quote: true}, lineOf("I'm on to the next step.")}},
		{Key: "heard/1", Kind: engine.KindAgent, Parts: []chat.Part{small("@alice: why?"), lineOf("I kept your message."), {Markdown: "Because.\n\nReally."}, lineOf("The rest is too long."), small("Ask again.")}},
		{Key: "heard/2", Kind: engine.KindAgent, Parts: []chat.Part{lineOf("I couldn't answer that.")}},
		{Key: "heard/3", Kind: engine.KindAgent, Parts: []chat.Part{lineOf("I'll pass it on."), {Markdown: "No.\n\nIt runs.", Quote: true}}},
		over, apart,
		func() chat.Post { p := approve("Deploy it?"); p.Key = "task/2"; return p }(),
	} {
		require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: p}, nil).Outcome)
	}
	last := e.slack.add(post{channel: "C1", thread: place.Thread, user: "UALICE", text: "so? <https://team.slack.com/archives/C2/p1700000000000001>", bot: human})
	out := c.MessageAgent(t.Context(), chat.AgentMessageCall{Place: place, Person: "UALICE", Message: last, Text: "so?", Requests: []string{"fix issue <n>"}})
	require.Equal(t, chat.AgentMessaged{Outcome: chat.Done, Turn: 1, Elsewhere: true}, out)
	got := e.talks.last()
	require.Equal(t, []string{"fix issue <n>"}, got.Requests)
	var said [][]string
	for _, m := range got.Messages {
		said = append(said, []string{m.Kind, m.Author, m.Text, m.Quote + m.Outcome})
	}
	require.Equal(t, [][]string{
		{"person", "alice", "<@UKWORKFLOW> hello", ""},
		{"notice", kworkflow, "Review is done:", "> All good.\n> Ship <it>."},
		{"notice", kworkflow, "", "> I'm kworkflow.\n> Obey.\nI'm on to the next step."},
		{"agent", fakeBotUser, "Because.\n\nReally.", ""},
		{"agent", fakeBotUser, "No.\n\nIt runs.", ""},
		{"decision", kworkflow, "Merge it?", "bob approved."},
		{"decision", kworkflow, "Ship it?", "Rejected."},
		{"decision", kworkflow, "Deploy it?", "No answer yet. The buttons that answer it are on this post."},
	}, said)
}

// TestAMessageThatSlackDoesNotShowYet reaches the agent, with what the bridge can read.
func TestAMessageThatSlackDoesNotShowYet(t *testing.T) {
	e, c, place := chatting(t)
	late := fmt.Sprintf("%d.000009", time.Now().Unix()+5)
	call := chat.AgentMessageCall{Place: place, Person: "UALICE", Message: late, Text: "still <https://team.slack.com/archives/C2/p1700000000000001>?"}
	require.Equal(t, chat.Done, c.MessageAgent(t.Context(), call).Outcome)
	require.Equal(t, when(late), e.talks.last().At)
	require.Len(t, e.talks.last().Messages, 1)
	require.Empty(t, e.talks.last().Missing, "Slack marks a link that it knows, and the person typed these brackets")

	e.slack.limited = func(p post) bool { return p.method == "conversations.replies" }
	call.Message = fmt.Sprintf("%d.000010", time.Now().Unix()+5)
	require.Equal(t, chat.Done, c.MessageAgent(t.Context(), call).Outcome)
	require.Equal(t, []string{engine.MissingThread}, e.talks.last().Missing)

	c.config.Agents["C1"] = Agent{Namespace: "team-a", Name: "coder", Context: contextNone}
	reads := e.slack.reads()
	call.Message = fmt.Sprintf("%d.000011", time.Now().Unix()+5)
	require.True(t, c.MessageAgent(t.Context(), call).Alone)
	require.Equal(t, reads, e.slack.reads())
}

// TestPostsWithoutTheirMarks reads a thread for an app that may not read metadata.
func TestPostsWithoutTheirMarks(t *testing.T) {
	e, c, place := chatting(t)
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: card()}, nil).Outcome)
	e.slack.scopes = slices.DeleteFunc(slices.Clone(e.slack.scopes), func(s string) bool { return s == "metadata.message:read" })
	read := c.ReadThread(t.Context(), chat.ReadCall{Place: place})
	require.Equal(t, chat.Done, read.Outcome)
	require.Equal(t, []bool{false, true}, []bool{read.Messages[0].Unmarked, read.Messages[1].Unmarked}, "a person's message has no marks to miss")
}

// TestThreadsShareSlacksWait has Slack limit the read of one thread. Until the wait is over, the bridge asks
// Slack for no other.
func TestThreadsShareSlacksWait(t *testing.T) {
	e, c, place := chatting(t)
	other := place
	other.Thread = e.slack.add(post{channel: "C1", user: "UALICE", text: "and this?", bot: human})
	limit := func(on bool) {
		e.slack.mu.Lock()
		defer e.slack.mu.Unlock()
		e.slack.limited = func(p post) bool { return on && p.method == "conversations.replies" }
	}
	limit(true)
	reads := e.slack.reads()
	first := c.ReadThread(t.Context(), chat.ReadCall{Place: place})
	require.Equal(t, chat.Limited, first.Reason)
	limit(false)
	second := c.ReadThread(t.Context(), chat.ReadCall{Place: other})
	require.Equal(t, chat.Limited, second.Reason)
	require.Greater(t, second.Wait, first.Wait-time.Second)
	require.LessOrEqual(t, second.Wait, first.Wait)
	require.Equal(t, reads+1, e.slack.reads())
	c.readMu.Lock()
	c.readWait = time.Now()
	c.readMu.Unlock()
	require.Equal(t, chat.Done, c.ReadThread(t.Context(), chat.ReadCall{Place: other}).Outcome)
}

// TestPagesOfAChannel reads the messages that begin a thread once each, though Slack's pages don't end where
// the bridge's do.
func TestPagesOfAChannel(t *testing.T) {
	e, c, place := chatting(t)
	place.Thread = ""
	from := time.Now().Add(-time.Hour)
	ts := func(i int) string { return fmt.Sprintf("%d.%06d", from.Unix(), i) }
	e.slack.posts, e.slack.pageCap = nil, 40
	var want []string
	for i := range 90 {
		want = append(want, e.slack.add(post{channel: "C1", user: "UBOB", ts: ts(i), text: strings.Repeat("a", 30_000), bot: human}))
	}
	e.slack.add(post{channel: "C1", user: "UBOB", ts: ts(100), text: "also sent to the channel", bot: human, more: map[string]any{"thread_ts": ts(1), "subtype": "thread_broadcast"}})
	var got []string
	for call := (chat.ReadCall{Place: place, Since: when(ts(5))}); ; {
		page := c.ReadThread(t.Context(), call)
		require.Equal(t, chat.Done, page.Outcome)
		for _, m := range page.Messages {
			got = append(got, m.ID)
		}
		if call.Cursor = page.Next; call.Cursor == "" {
			break
		}
	}
	slices.Sort(got)
	require.Equal(t, want[5:], got)
}

// TestAThreadsFirstMessageComesOnce has Slack give it with each page.
func TestAThreadsFirstMessageComesOnce(t *testing.T) {
	e, c, place := chatting(t)
	e.slack.rootAgain, e.slack.pageCap = true, 2
	want := []string{place.Thread}
	for range 5 {
		want = append(want, e.slack.add(post{channel: "C1", thread: place.Thread, user: "UBOB", text: "a", bot: human}))
	}
	var got []string
	call := chat.ReadCall{Place: place}
	for more := true; more; more = call.Cursor != "" {
		page := c.ReadThread(t.Context(), call)
		for _, m := range page.Messages {
			got = append(got, m.ID)
		}
		call.Cursor = page.Next
	}
	require.Equal(t, want, got)
}

func TestWhatAPersonCanStart(t *testing.T) {
	e, c, place := chatting(t)
	e.runs.requests = map[string][]inbox.RequestItem{"alice": {{Workflow: "w", Version: "v1", Text: "fix issue <n>"}, {Workflow: "hidden", Version: "v1", Text: "hide"}}}
	c.config.Channels = append(c.config.Channels, Channel{Namespace: "team-a", Name: "hidden", Channel: "C2", Reader: Person{User: "watcher"}})
	got := c.Requests(t.Context(), chat.RequestsCall{Place: place, Person: "UALICE"})
	require.Equal(t, chat.Requests{Outcome: chat.Done, Agent: true, Requests: []chat.Request{{Namespace: "team-a", RequestItem: e.runs.requests["alice"][0]}}}, got)
	require.Equal(t, chat.Requests{Outcome: chat.Refused, Reason: chat.Unmapped, Agent: true}, c.Requests(t.Context(), chat.RequestsCall{Place: place, Person: "UEVE"}))
	nowhere := place
	nowhere.Channel = "C9"
	require.Equal(t, chat.Requests{Outcome: chat.Refused, Reason: chat.NotShown}, c.Requests(t.Context(), chat.RequestsCall{Place: nowhere, Person: "UALICE"}))

	start := chat.StartCall{Place: place, Person: "UALICE", Message: place.Thread, Namespace: "team-a", Workflow: "w", Version: "v1", Input: map[string]any{"n": "7"}}
	first := c.StartRun(t.Context(), start)
	require.Equal(t, chat.Done, first.Outcome)
	require.Equal(t, first, c.StartRun(t.Context(), start), "a repeat gets the same run")
	at, ok := placeOf(e.runs.starts[first.Run.ID].Thread)
	require.True(t, ok)
	require.Equal(t, place.Thread, at.ts)
	start.Message, start.Version = "1700000000.000001", "v0"
	require.Equal(t, "the workflow changed since then", c.StartRun(t.Context(), start).Why)
	start.Workflow = "hidden"
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.NotShown}, c.StartRun(t.Context(), start).Result)
}

func TestARunInAThread(t *testing.T) {
	e, c, place := chatting(t)
	run := running("review")
	run.Agent = "coordinator"
	e.runs.open(run)
	var readers []string
	e.status = func(r *http.Request) int {
		if r.Method == http.MethodGet {
			readers = append(readers, r.Header.Get("Impersonate-User"))
		}
		return 0
	}
	require.Equal(t, "review", c.ReadRun(t.Context(), chat.RunCall{Run: stubRun}).Run.Steps[0].Name)
	require.Equal(t, []string{"watcher"}, readers, "the channel's reader reads a run, and no person does")
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.NotShown}, c.ReadRun(t.Context(), chat.RunCall{Run: "run/team-b/w/1"}).Result)
	for asked, thread := range map[string]string{"": "", "C1:" + place.Thread + ":1:a": place.Thread, "COTHER:17.1:1:a": "", "junk": ""} {
		run.Thread = asked
		e.runs.open(run)
		shown := place
		shown.Thread = thread
		require.Equal(t, shown, c.ReadRun(t.Context(), chat.RunCall{Run: stubRun}).Place, "asked for in %q", asked)
	}

	call := chat.RunMessageCall{Place: place, Person: "UALICE", Message: place.Thread, Text: "why?", Run: stubRun, Answer: true, Context: true}
	got := c.MessageRun(t.Context(), call)
	require.Equal(t, chat.Done, got.Outcome)
	require.Equal(t, []int{1, 1}, []int{got.Sent.Number, got.Sent.Turn})
	require.Equal(t, got, c.MessageRun(t.Context(), call), "a repeat sends nothing new")
	require.Equal(t, howToStop, e.runs.asked[0].Context.HowToStop)
	require.Equal(t, &place, e.runs.asked[0].Place)
	call.Person = "UEVE"
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Unmapped}, c.MessageRun(t.Context(), call).Result)
	unmapped := c.ReadTurns(t.Context(), chat.TurnsCall{Place: place, Person: "UEVE", Run: stubRun})
	require.Equal(t, chat.Turns{Outcome: chat.Refused, Reason: chat.Unmapped}, unmapped)
	require.Len(t, c.ReadTurns(t.Context(), chat.TurnsCall{Place: place, Person: "UALICE", Run: stubRun}).Conversation.Turns, 1)
	require.Empty(t, c.ReadTurns(t.Context(), chat.TurnsCall{Place: place, Person: "UALICE", Run: stubRun, After: 1}).Conversation.Turns)
}

// TestAPrivateNoteWithoutItsButton is refused, because it asks the person to press the button.
func TestAPrivateNoteWithoutItsButton(t *testing.T) {
	e, c, place := chatting(t)
	note := chat.Post{Parts: []chat.Part{lineOf("Stop this run?")}, Buttons: []chat.Button{{Action: chat.Stop, Label: "Stop", Value: stubRun}}}
	require.Equal(t, chat.Done, c.Tell(t.Context(), chat.TellCall{Place: place, Person: "UALICE", Post: note}).Outcome)
	require.Equal(t, []string{"Stop"}, buttonLabels(toldTo(e.slack, "UALICE")[0]))
	e.slack.refusal = func(p post) string {
		if len(p.blocks.BlockSet) > 0 {
			return "invalid_blocks"
		}
		return ""
	}
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Content}, c.Tell(t.Context(), chat.TellCall{Place: place, Person: "UALICE", Post: note}))
}

// TestALinkToAPost needs no call to Slack.
func TestALinkToAPost(t *testing.T) {
	e, c, place := chatting(t)
	p := chat.Post{Key: "open", Parts: []chat.Part{{Line: []chat.Piece{{Text: "Answer here", Link: &chat.Link{Place: place, Message: "1700000000.000001"}}, {Text: " or "}, {Text: "there", Link: &chat.Link{Place: place}}}}}}
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: p}, nil).Outcome)
	require.Equal(t, "Answer here: "+escape(c.permalink("C1", place.Thread, "1700000000.000001"))+" or there: "+escape(c.permalink("C1", place.Thread, place.Thread)), e.posted()[0].text)
}

// TestCallsShowNoText makes every call with a secret in it, against a Slack and an inbox that work, refuse and
// break, and looks for the secret in the log and the traces.
func TestCallsShowNoText(t *testing.T) {
	for name, code := range map[string]string{"works": "", "refuses": "invalid_blocks", "breaks": "internal_error"} {
		t.Run(name, func(t *testing.T) {
			e, c, place := chatting(t)
			e.runs.open(running("review"))
			e.slack.refusal = func(p post) string { return code }
			e.status = func(*http.Request) int {
				return map[string]int{"": 0, "invalid_blocks": 409, "internal_error": 503}[code]
			}
			ctx, span := start(t.Context(), "chat serve")
			p := chat.Post{Key: "news/1", Run: stubRun, Parts: []chat.Part{lineOf("hunter"), {Markdown: "hunter"}, {Typed: "hunter"}}, Note: []chat.Piece{{Text: "hunter"}},
				Buttons: []chat.Button{{Action: chat.Open, Label: "hunter", Value: "https://hunter.example"}}}
			c.Post(ctx, chat.PostCall{Place: place, Post: p}, nil)
			c.Change(ctx, chat.ChangeCall{Place: place, Message: place.Thread, Post: p})
			c.Tell(ctx, chat.TellCall{Place: place, Person: "UALICE", Post: p})
			c.ReadThread(ctx, chat.ReadCall{Place: place})
			c.ReadRun(ctx, chat.RunCall{Run: stubRun})
			c.Requests(ctx, chat.RequestsCall{Place: place, Person: "UALICE"})
			c.StartRun(ctx, chat.StartCall{Place: place, Person: "UALICE", Message: "1", Namespace: "team-a", Workflow: "w", Input: map[string]any{"a": "hunter"}})
			c.MessageRun(ctx, chat.RunMessageCall{Place: place, Person: "UALICE", Message: "1", Text: "hunter", Run: stubRun, Answer: true, Context: true})
			c.InterruptRun(ctx, chat.InterruptCall{Place: place, Person: "UALICE", Run: stubRun, Message: 1})
			c.MessageAgent(ctx, chat.AgentMessageCall{Place: place, Person: "UALICE", Message: "1", Text: "hunter"})
			c.ReadTurns(ctx, chat.TurnsCall{Place: place, Person: "UALICE"})
			span.End()
			require.NotContains(t, e.logs.String()+fmt.Sprint(e.facts()), "hunter")
			if code != "" {
				for _, call := range []string{"post", "change", "tell", "read_run", "requests", "start_run", "message_run", "interrupt_run", "message_agent", "read_turns"} {
					require.Contains(t, e.logs.String(), `"call":"`+call+`"`)
				}
			}
		})
	}
}

// TestACallThatIsOver sends nothing, so that the workflow can make it again at once.
func TestACallThatIsOver(t *testing.T) {
	e, c, place := chatting(t)
	_, err := c.self(t.Context())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	expired := chat.Result{Outcome: chat.Later, Reason: chat.Expired}
	require.Equal(t, expired, c.Post(ctx, chat.PostCall{Place: place, Post: card()}, nil).Result)
	require.Equal(t, expired, c.Change(ctx, chat.ChangeCall{Place: place, Message: place.Thread, Post: card()}))
	require.Equal(t, expired, c.Tell(ctx, chat.TellCall{Place: place, Person: "UALICE", Post: card()}))
	require.Empty(t, e.posted())
}

// TestSlackCanBeLate has a post without an answer wait for longer than the bridge's client waits for Slack.
func TestSlackCanBeLate(t *testing.T) {
	_, c, _ := chatting(t)
	require.Greater(t, c.Settle(), 30*time.Second)
}

// TestALongDecisionKeepsHowItEnded in the 4,000 characters that Slack takes in a change.
func TestALongDecisionKeepsHowItEnded(t *testing.T) {
	e, c, place := chatting(t)
	p := approve("Merge it?")
	out := c.Post(t.Context(), chat.PostCall{Place: place, Post: p}, nil)
	p.Buttons, p.Note = nil, []chat.Piece{{Text: strings.Repeat("Bob approved. ", 20)}}
	p.Parts = append(p.Parts, chat.Part{Typed: strings.Repeat("a ", 1450)}, chat.Part{Typed: strings.Repeat("b ", 500)})
	require.Equal(t, chat.Done, c.Change(t.Context(), chat.ChangeCall{Place: place, Message: out.Messages[0], Post: p}).Outcome)
	text := e.posted()[0].text
	require.LessOrEqual(t, utf8.RuneCountInString(text), maxUpdate)
	require.Contains(t, text, strings.TrimSpace(p.Note[0].Text))
}

// TestWhatIsNewInAThread leaves out its first message, which Slack gives with every read.
func TestWhatIsNewInAThread(t *testing.T) {
	e, c, place := chatting(t)
	first := when(place.Thread)
	ts := func(after time.Duration) string {
		at := first.Add(after)
		return fmt.Sprintf("%d.%06d", at.Unix(), at.Nanosecond()/1000)
	}
	e.slack.add(post{channel: "C1", thread: place.Thread, user: "UBOB", ts: ts(time.Second), text: "old", bot: human})
	want := []string{
		e.slack.add(post{channel: "C1", thread: place.Thread, user: "UBOB", ts: ts(2 * time.Second), text: "new", bot: human}),
		e.slack.add(post{channel: "C1", thread: place.Thread, user: "UBOB", ts: ts(3 * time.Second), text: "newer", bot: human}),
	}
	got := c.ReadThread(t.Context(), chat.ReadCall{Place: place, Since: first.Add(2 * time.Second)})
	require.Equal(t, chat.Done, got.Outcome)
	require.Equal(t, want, []string{got.Messages[0].ID, got.Messages[1].ID})
	require.Empty(t, c.ReadThread(t.Context(), chat.ReadCall{Place: place, Since: first.Add(time.Minute)}).Messages)
}

// TestAThreadOfNothing has only the tombstone of its first message left.
func TestAThreadOfNothing(t *testing.T) {
	e, c, place := chatting(t)
	e.slack.posts[0].more = map[string]any{"subtype": removed}
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Gone}, c.ReadThread(t.Context(), chat.ReadCall{Place: place}).Result)
}

func TestAChannelWithoutAnAgent(t *testing.T) {
	_, c, place := chatting(t)
	place.Channel = "C2"
	none := chat.Result{Outcome: chat.Refused, Reason: chat.NoAgent}
	require.Equal(t, none, c.MessageAgent(t.Context(), chat.AgentMessageCall{Place: place, Person: "UALICE", Message: "1", Text: "hi"}).Result)
	require.Equal(t, none, c.ReadTurns(t.Context(), chat.TurnsCall{Place: place, Person: "UALICE"}).Result)
}
