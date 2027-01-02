package engine_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
)

// heardContext is the context an agent reads in a turn's message.
type heardContext struct {
	Omitted  int
	Missing  []string
	Files    []string
	Messages []engine.ContextMessage
}

// around is what the agent gets around the message in opening, or nil without a context.
func around(t *testing.T, opening string) *heardContext {
	t.Helper()
	var m struct{ Context *heardContext }
	if err := json.Unmarshal([]byte(opening[strings.LastIndex(opening, "\n")+1:]), &m); err != nil {
		t.Fatal(err)
	}
	if (m.Context != nil) != strings.Contains(opening[:strings.LastIndex(opening, "\n")], `"context" is`) {
		t.Errorf("the preamble explains a context only when there is one:\n%s", opening)
	}
	return m.Context
}

// brief is c in one line: what is omitted and missing, and the text of each message.
func brief(c *heardContext) string {
	if c == nil {
		return "none"
	}
	out := []string{fmt.Sprint(c.Omitted)}
	for _, what := range c.Missing {
		out = append(out, "no "+what)
	}
	out = append(out, c.Files...)
	for _, m := range c.Messages {
		text := m.Text
		if !m.Edited.IsZero() {
			text += " (edited)"
		}
		out = append(out, text)
	}
	return strings.Join(out, ", ")
}

func second(s int) time.Time { return time.Unix(1_700_000_000+int64(s), 100_000).UTC() }

// inThread is a message at second s with what the bridge read before it.
func inThread(text string, s int, ms ...engine.ContextMessage) engine.Message {
	m := from(text)
	m.Via = "slack-bridge"
	m.Context = &engine.MessageContext{At: second(s), Messages: ms}
	return m
}

func wrote(kind string, s int, text string) engine.ContextMessage {
	return engine.ContextMessage{Author: "bob", Kind: kind, At: second(s), Text: text}
}

func person(s int, text string) engine.ContextMessage { return wrote(engine.KindPerson, s, text) }

func replied(s int, text string) engine.ContextMessage { return wrote(engine.KindAgent, s, text) }

// leftOut is m whose bridge left out n messages, the last one at second s.
func leftOut(m engine.Message, n, s int) engine.Message {
	m.Context.Omitted, m.Context.LastOmitted = n, second(s)
	return m
}

func edited(m engine.ContextMessage, s int) engine.ContextMessage {
	m.Edited = second(s).Truncate(time.Second)
	return m
}

// talkInOrder sends each message after the turn before it ends, and returns what the agent got.
func talkInOrder(t *testing.T, stages func(int) []fakea2a.Stage, ms ...engine.Message) []string {
	t.Helper()
	fake := fakea2a.New(stages)
	env := newEnv(t, fake)
	var outs []*said
	for i, m := range ms {
		outs = append(outs, say(env, time.Duration(i+1)*time.Minute, m)...)
	}
	converse(t, env, engine.ConversationInput{})
	allTaken(t, outs)
	return messages(fake)
}

func TestTheAgentGetsWhatItHasntHad(t *testing.T) {
	root, side := person(0, "root"), wrote(engine.KindBot, 1, "side")
	linked := person(0, "linked")
	linked.Linked = engine.LinkedMessage
	failedRead := inThread("two", 5)
	failedRead.Context.Missing = []string{engine.MissingThread}
	files := inThread("two", 5)
	files.Context.Files = []string{"a.png"}
	linkedOut := inThread("two", 5, linked)
	linkedOut.Context.LinkedOmitted = 4
	badLink := inThread("two", 5, person(4, "more"))
	badLink.Context.Missing = []string{engine.MissingLink}
	ownOut, ownOut2 := inThread("one", 2, root), inThread("three", 11, root)
	ownOut.Context.OmittedReplies, ownOut2.Context.OmittedReplies = 3, 4
	sameSecond := leftOut(inThread("two", 9, root, person(8, "new")), 6, 2)
	sameSecond.Context.LastOmitted = second(2).Truncate(time.Second)
	first := inThread("one", 2, root, side)

	for name, tc := range map[string]struct {
		ms   []engine.Message
		want []string
	}{
		"nothing around":                      {[]engine.Message{inThread("one", 2)}, []string{"none"}},
		"no context":                          {[]engine.Message{from("one")}, []string{"none"}},
		"the whole thread first":              {[]engine.Message{first}, []string{"0, root, side"}},
		"left out":                            {[]engine.Message{leftOut(inThread("one", 9, root, replied(1, "mine"), side), 6, 5)}, []string{"6, root, mine, side"}},
		"left out before":                     {[]engine.Message{first, leftOut(inThread("two", 9, root, person(8, "new")), 6, 1)}, []string{"0, root, side", "0, new"}},
		"an edit left out in the same second": {[]engine.Message{first, sameSecond}, []string{"0, root, side", "6, new"}},
		"the agent's own left out":            {[]engine.Message{ownOut, inThread("two", 9, person(8, "new")), ownOut2}, []string{"3, root", "0, new", "none"}},
		"what kworkflow posted":               {[]engine.Message{first, inThread("two", 5, root, side, wrote(engine.KindDecision, 3, "Run rm?"), wrote(engine.KindNotice, 4, "gone back"))}, []string{"0, root, side", "none"}},
		"nothing new":                         {[]engine.Message{first, inThread("two", 5, root, side, person(2, "one"), replied(3, "mine"))}, []string{"0, root, side", "none"}},
		"after a bridge that sent none":       {[]engine.Message{from("one"), inThread("two", 5, root, side, person(2, "one"), replied(3, "mine"))}, []string{"none", "0, root, side, one, mine"}},
		"side talk":                           {[]engine.Message{first, inThread("two", 5, root, side, person(2, "one"), replied(3, "mine"), person(4, "new"))}, []string{"0, root, side", "0, new"}},
		"side talk left out":                  {[]engine.Message{first, leftOut(inThread("two", 5, root, person(4, "new")), 4, 3)}, []string{"0, root, side", "4, new"}},
		"deleted since":                       {[]engine.Message{first, inThread("two", 5, root)}, []string{"0, root, side", "none"}},
		"an edit it hasn't had":               {[]engine.Message{first, inThread("two", 5, edited(root, 4), edited(side, 1))}, []string{"0, root, side", "0, root (edited)"}},
		"an edit once":                        {[]engine.Message{first, inThread("two", 5, edited(root, 4)), inThread("three", 7, edited(root, 4))}, []string{"0, root, side", "0, root (edited)", "none"}},
		// Bob edits it in the second in which "one" was sent, after Slack took "one".
		"an edit in the same second": {[]engine.Message{first, inThread("two", 5, edited(root, 2))}, []string{"0, root, side", "0, root (edited)"}},
		"a new edited message":       {[]engine.Message{first, inThread("two", 5, edited(person(3, "new"), 4))}, []string{"0, root, side", "0, new"}},
		"a link to something old":    {[]engine.Message{first, linkedOut}, []string{"0, root, side", "4, linked"}},
		"files":                      {[]engine.Message{first, files}, []string{"0, root, side", "0, a.png"}},
		"a failed read heals": {[]engine.Message{first, failedRead, inThread("three", 7, root, side, person(2, "one"), person(4, "new"), person(5, "two"))},
			[]string{"0, root, side", "0, no thread", "0, new, two"}},
		"a failed link doesn't repeat the thread": {[]engine.Message{first, badLink, inThread("three", 7, person(4, "more"), person(5, "two"))},
			[]string{"0, root, side", "0, no link, more", "none"}},
		// Slack delivers "one" late, after "two".
		"out of order": {[]engine.Message{inThread("two", 5, root, side), first, inThread("three", 7, root, side, person(5, "two"))}, []string{"0, root, side", "none", "none"}},
	} {
		t.Run(name, func(t *testing.T) {
			var got []string
			for _, opening := range talkInOrder(t, replies, tc.ms...) {
				got = append(got, brief(around(t, opening)))
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("the agent got\n%q, want\n%q", got, tc.want)
			}
		})
	}
}

func TestAMessageInContextReachesTheAgentAsSent(t *testing.T) {
	ms := []engine.ContextMessage{
		{Author: "UEVE", Kind: engine.KindForwarded, At: second(1), Linked: engine.LinkedThread, Text: "look", Cut: true, Files: []string{"a.png"}},
		{Author: "kworkflow", Kind: engine.KindDecision, At: second(1), Text: "Plan A", Outcome: "alice approved."},
	}
	got := around(t, talkInOrder(t, replies, inThread("one", 2, ms...))[0]).Messages
	if !reflect.DeepEqual(got, ms) {
		t.Errorf("the agent got %+v, want %+v", got, ms)
	}
}

// The agent hears with every message what the person can start, and that it can't start it itself.
func TestTheAgentKnowsWhatStartsARun(t *testing.T) {
	const cannot = "The chat service starts those, and you can't."
	ask := func(text string, at int) engine.Message {
		m := inThread(text, at)
		m.Context.Requests = []string{"fix issue"}
		return m
	}
	got := talkInOrder(t, replies, ask("one", 1), ask("two", 3), inThread("three", 5, person(4, "side")))
	for i, opening := range got {
		if told := strings.Contains(opening, cannot) && strings.Contains(opening, `"requests":["fix issue"]`); told != (i < 2) {
			t.Errorf("message %d: %s", i+1, opening)
		}
	}
}

// After a turn fails, the agent may not have had its context, so the next turn repeats it.
func TestAFailedTurnsContextComesAgain(t *testing.T) {
	got := talkInOrder(t, func(i int) []fakea2a.Stage {
		if i == 1 {
			return []fakea2a.Stage{{State: failed}}
		}
		return replies(i)
	}, inThread("one", 1), inThread("two", 3, person(1, "one"), person(2, "side")),
		inThread("three", 4, person(1, "one"), person(2, "side"), person(3, "two")))
	if last := brief(around(t, got[2])); last != "0, side, two" {
		t.Errorf("the turn after the failed one got %s", last)
	}
}

// The session goes before the second message. That turn opens a new session, whether or not
// its message has a context, and the new session gets the whole thread as soon as one has.
func TestANewSessionGetsTheWholeThread(t *testing.T) {
	thread := []engine.ContextMessage{person(0, "root"), person(1, "one"), replied(2, "mine"), person(3, "side")}
	next := append(slices.Clone(thread), person(4, "two"), person(5, "more"))
	for name, tc := range map[string]struct {
		second engine.Message
		want   string
	}{
		"with context": {inThread("two", 4, thread...), "0, root, one, mine, side"},
		"without":      {from("two"), "none"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(replies)
			env := newEnv(t, fake)
			say(env, time.Second, inThread("one", 1, thread[0]))
			env.RegisterDelayedCallback(func() { fake.DeleteSession("ctx-0") }, time.Minute)
			say(env, 2*time.Minute, tc.second)
			say(env, 3*time.Minute, inThread("three", 6, next...))
			say(env, 4*time.Minute, inThread("four", 8, append(next, person(6, "three"), person(7, "last"))...))
			turns := converse(t, env, engine.ConversationInput{})
			got := messages(fake)
			if len(got) != 4 || !turns[1].NewSession || turns[1].Reply == "" || turns[2].NewSession {
				t.Fatalf("the agent got %d messages, turns = %+v", len(got), turns)
			}
			for i, want := range []string{tc.want, "0, root, one, mine, side, two, more", "0, last"} {
				if c := brief(around(t, got[i+1])); c != want {
					t.Errorf("message %d has %s, want %s", i+2, c, want)
				}
			}
			if sessions := continued(fake); !slices.Equal(sessions, []any{"", "", "ctx-1", "ctx-1"}) {
				t.Errorf("sessions = %v", sessions)
			}
		})
	}
}

// Bob writes "two" before the bridge posts the reply to "one", and then the session goes.
func TestAReplyPostedLateReachesTheNewSession(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: working, Polls: 3}, {State: completed, Text: fmt.Sprint("reply ", i)}}
	})
	env := newEnv(t, fake)
	root := person(0, "root")
	say(env, time.Second, inThread("one", 1, root))
	env.RegisterDelayedCallback(func() { fake.DeleteSession("ctx-0") }, 2500*time.Millisecond)
	say(env, 2*time.Second, inThread("two", 2, root, person(1, "one")))
	say(env, 3*time.Minute, inThread("three", 5, root, person(1, "one"), person(2, "two"), replied(3, "reply 0"), replied(4, "reply 1")))
	turns := converse(t, env, engine.ConversationInput{})
	if got := messages(fake); !turns[1].NewSession || brief(around(t, got[len(got)-1])) != "0, root, one, two, reply 0, reply 1" {
		t.Errorf("turns = %+v, and the last message is %s", turns, got[len(got)-1])
	}
}

func TestContextEndsWithItsTurn(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 1 {
			return []fakea2a.Stage{{State: failed}}
		}
		return []fakea2a.Stage{{State: working, Polls: 3}, {State: completed, Text: "ok"}}
	})
	env := newEnv(t, fake)
	say(env, time.Second, inThread("one", 2, person(1, "secret")), inThread("two", 3, person(1, "secret")))
	env.RegisterDelayedCallback(func() {
		if turns := turnsOf(t, env); turns[0].State != engine.TurnWorking || turns[1].State != engine.TurnWaiting || turns[0].Context != nil || turns[1].Context != nil {
			t.Errorf("a read of open turns shows %+v", turns)
		}
	}, 3*time.Second)
	converse(t, env, engine.ConversationInput{TurnsPerRun: 2})
	can, ok := errors.AsType[*workflow.ContinueAsNewError](env.GetWorkflowError())
	if !ok {
		t.Fatal(env.GetWorkflowError())
	}
	var next engine.ConversationInput
	if err := converter.GetDefaultDataConverter().FromPayloads(can.Input, &next); err != nil {
		t.Fatal(err)
	}
	for _, turn := range next.Turns {
		if turn.Context != nil {
			t.Errorf("the finished turn %d keeps its context", turn.N)
		}
	}
	if !next.Heard.Equal(second(2)) {
		t.Errorf("the next run has heard up to %s, want turn 1's message", next.Heard)
	}
}

// biggest is a message whose context takes exactly MaxContextSize, and over one byte more.
func biggest(s int) (m, over engine.Message) {
	m = inThread("go", s, person(1, ""))
	b, _ := json.Marshal(m.Context)
	m.Context.Messages[0].Text = strings.Repeat("x", engine.MaxContextSize-len(b))
	over = inThread("go", s, person(1, m.Context.Messages[0].Text+"x"))
	return m, over
}

// nextRun is what a conversation that waits on its first turn continues with after it got ms.
func nextRun(t *testing.T, ms []engine.Message) engine.ConversationInput {
	t.Helper()
	env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: working, Polls: 1}, fakea2a.Stage{State: completed, Text: "ok"})))
	say(env, time.Second, from("first"))
	outs := say(env, 2*time.Second, ms...)
	converse(t, env, engine.ConversationInput{TurnsPerRun: 1})
	allTaken(t, outs)
	can, ok := errors.AsType[*workflow.ContinueAsNewError](env.GetWorkflowError())
	if !ok {
		t.Fatalf("error = %v, want continue-as-new", env.GetWorkflowError())
	}
	var next engine.ConversationInput
	if err := converter.GetDefaultDataConverter().FromPayloads(can.Input, &next); err != nil {
		t.Fatal(err)
	}
	if size := can.Input.Size(); size > engine.MaxValueBytes+1<<10 {
		t.Errorf("the next run's input takes %d bytes, over %d", size, engine.MaxValueBytes)
	}
	if n := len(next.Turns); n < len(ms) {
		t.Fatalf("the next run has %d turns, want %d", n, len(ms))
	}
	next.Turns = next.Turns[len(next.Turns)-len(ms):]
	return next
}

// As many messages wait as may, each as big as may be, with a context as big as may be. The last to come lose theirs.
func TestAFullConversationCarriesItsContext(t *testing.T) {
	for name, around := range map[string]func(i int) *engine.MessageContext{
		"messages": func(i int) *engine.MessageContext { m, _ := biggest(i + 2); return m.Context },
		"requests": func(i int) *engine.MessageContext {
			c := inThread("go", i+2).Context
			c.Requests, c.HowToStop = []string{strings.Repeat("<", 2700)}, strings.Repeat("<", 2600)
			return c
		},
	} {
		t.Run(name, func(t *testing.T) {
			full := make([]engine.Message, engine.MaxWaiting)
			for i := range full {
				full[i], _ = biggest(i + 2)
				full[i].Text, full[i].Context = strings.Repeat("x", engine.MaxMessageSize-150), around(i)
			}
			kept := 0
			for i, turn := range nextRun(t, full).Turns {
				if turn.State != engine.TurnWaiting || turn.Text != full[i].Text {
					t.Fatalf("turn %d is %s", turn.N, turn.State)
				}
				if !slices.Contains(turn.Context.Missing, engine.MissingThread) {
					if kept++; kept != i+1 {
						t.Errorf("turn %d has its context, and one before it doesn't", turn.N)
					}
				} else if !slices.Equal(turn.Context.Missing, []string{engine.MissingThread}) || !turn.Context.At.Equal(full[i].Context.At) {
					t.Errorf("turn %d lost its context, which says only %+v", turn.N, turn.Context)
				}
			}
			if kept < 16 || kept == len(full) {
				t.Errorf("%d turns keep their context, want at least 16 and not all", kept)
			}
		})
	}
}

// TestAConversationCarriesMessagesOfAngleBrackets, which take six times as many bytes in Temporal as their writer sees.
// The ones that it has no room for are refused.
func TestAConversationCarriesMessagesOfAngleBrackets(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: working, Polls: 1}, fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	say(env, time.Second, from("first"))
	full := make([]engine.Message, engine.MaxWaiting)
	for i := range full {
		full[i] = from(strings.Repeat("<>&", 1300))
	}
	outs := say(env, 2*time.Second, full...)
	converse(t, env, engine.ConversationInput{TurnsPerRun: 1})
	taken := 0
	for _, out := range outs {
		if out.rejected == nil {
			taken++
		} else if got := rejectionType(t, &outcome{rejected: out.rejected}); got != engine.ErrNoMoreMessages {
			t.Fatalf("refused with %s", got)
		}
	}
	if taken < 30 || taken == len(full) {
		t.Errorf("the conversation took %d of %d", taken, len(full))
	}
	can, ok := errors.AsType[*workflow.ContinueAsNewError](env.GetWorkflowError())
	if !ok {
		t.Fatalf("error = %v, want continue-as-new", env.GetWorkflowError())
	}
	if size := can.Input.Size(); size > engine.MaxValueBytes {
		t.Errorf("the next run's input takes %d bytes, over %d", size, engine.MaxValueBytes)
	}
}

func TestADroppedContextSaysWhatItHad(t *testing.T) {
	var ms []engine.Message
	for i := range 60 {
		m, _ := biggest(i + 2)
		ms = append(ms, m)
	}
	linked := inThread("go", 80, person(1, "linked"))
	linked.Context.Messages[0].Linked = engine.LinkedMessage
	linked.Context.Files = []string{strings.Repeat("f", 1000)}
	unread := inThread("go", 81)
	unread.Context.Missing, unread.Context.Files = []string{engine.MissingLink}, []string{strings.Repeat("f", 1000)}
	turns := nextRun(t, append(ms, linked, unread)).Turns
	for _, turn := range turns[len(turns)-2:] {
		if c := turn.Context; !slices.Equal(c.Missing, []string{"thread", "link", "file"}) || len(c.Messages) != 0 || len(c.Files) != 0 {
			t.Errorf("turn %d has %+v", turn.N, c)
		}
	}
}

func TestAContextTheConversationRefuses(t *testing.T) {
	m, over := biggest(2)
	noVia, noTime, kind, link, missing := inThread("hi", 2), inThread("hi", 2), inThread("hi", 2, wrote("admin", 1, "x")), inThread("hi", 2, person(1, "x")), inThread("hi", 2)
	noVia.Via = ""
	noTime.Context.At = time.Time{}
	link.Context.Messages[0].Linked = "elsewhere"
	missing.Context.Missing = []string{"nothing"}
	fake := fakea2a.New(replies)
	env := newEnv(t, fake)
	outs := say(env, time.Second, m, over, noTime, kind, link, missing, noVia)
	converse(t, env, engine.ConversationInput{})
	allTaken(t, outs[:1])
	for i, want := range []string{engine.ErrInvalidResponse, engine.ErrInvalidResponse, engine.ErrInvalidResponse, engine.ErrInvalidResponse, engine.ErrInvalidResponse, engine.ErrIneligible} {
		if got := rejectionType(t, &outcome{rejected: outs[i+1].rejected}); got != want {
			t.Errorf("context %d was refused with %s, want %s", i+1, got, want)
		}
	}
}

// A retry brings what the thread says by then. The turn keeps the first context.
func TestARetryWithAnotherContextChangesNothing(t *testing.T) {
	c, fake := conversationWorker(t, worker.Options{}, func(i int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: working, Polls: 1}, {State: completed, Text: fmt.Sprint("reply ", i)}}
	})
	in := engine.ConversationInput{ConversationKey: chat, IdleTimeout: time.Hour, TurnsPerRun: 1}
	c.send(in, inThread("one", 1), "m1")
	c.send(in, inThread("two", 3, person(1, "one"), person(2, "side")), "m2")
	run, _ := c.conversationRun()
	if n := c.send(in, inThread("two", 3, person(1, "one")), "m2"); n != 2 {
		t.Errorf("the retry is turn %d", n)
	}
	eventually(t, "the conversation to continue as new", func() bool { next, _ := c.conversationRun(); return next != run })
	if n := c.send(in, inThread("two", 3, person(1, "one")), "m2"); n != 2 {
		t.Errorf("the retry after continue-as-new is turn %d", n)
	}
	c.turnDone(c.send(in, inThread("three", 5, person(1, "one"), person(2, "side"), person(3, "two"), person(4, "new")), "m3"))
	got := messages(fake)
	if len(got) != 3 || brief(around(t, got[1])) != "0, side" || brief(around(t, got[2])) != "0, new" {
		t.Errorf("the agent got %q", got)
	}
}

// The second message finds its session gone, and the third a conversation that ended idle.
func TestAThreadOnTheDevServer(t *testing.T) {
	c, fake := conversationWorker(t, worker.Options{}, replies)
	in := engine.ConversationInput{ConversationKey: chat, IdleTimeout: 2 * time.Second}
	root := person(0, "root")
	c.send(in, inThread("one", 1, root), "m1")
	c.turnDone(1)
	fake.DeleteSession("ctx-0")
	c.send(in, inThread("two", 3, root, person(1, "one"), replied(2, "mine")), "m2")
	eventually(t, "the conversation to end idle", func() bool {
		_, status := c.conversationRun()
		return status == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	})
	run, _ := c.conversationRun()
	c.recordHistory(c.runHistory(chat.ID(), run), chat.ID(), "conversation_context_v1")
	c.send(in, inThread("three", 5, root, person(1, "one"), replied(2, "mine"), person(3, "two"), replied(4, "again")), "m3")
	eventually(t, "the agent to get the third message", func() bool { return len(fake.Opens()) == 3 })
	var got []string
	for _, m := range messages(fake) {
		got = append(got, brief(around(t, m)))
	}
	if want := []string{"0, root", "0, root, one, mine", "0, root, one, mine, two, again"}; !slices.Equal(got, want) {
		t.Errorf("a new conversation and each new session get the whole thread: got %q, want %q", got, want)
	}
}

// TestWhatAThreadGivesARun has a run's input say how many messages were left out of the thread, of every kind that
// the bridge leaves out, and has it lack the phrases that the agent may get, and always have a list of messages.
func TestWhatAThreadGivesARun(t *testing.T) {
	at := time.Date(2027, 1, 1, 10, 0, 0, 0, time.UTC)
	talk := (&engine.MessageContext{At: at, Omitted: 2, OmittedReplies: 1, LinkedOmitted: 3, Requests: []string{"build this"},
		LastOmitted: at, Messages: []engine.ContextMessage{{Author: "alice", Kind: engine.KindPerson, At: at, Text: "hi"}}}).Talk()
	b, err := json.Marshal(talk)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got["omitted"] != float64(6) || len(got["messages"].([]any)) != 1 || got["messages"].([]any)[0].(map[string]any)["author"] != "alice" {
		t.Errorf("the thread is %s, want 6 left out and alice's message", b)
	}
	if _, has := got["requests"]; has {
		t.Errorf("the thread is %s, and it lists the phrases that the agent may get", b)
	}
	empty, _ := json.Marshal((&engine.MessageContext{At: at}).Talk())
	if want := `{"omitted":0,"messages":[]}`; string(empty) != want {
		t.Errorf("an empty thread is %s, want %s", empty, want)
	}
}
