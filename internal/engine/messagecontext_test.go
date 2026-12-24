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
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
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

// inThread is a message at second s that before others precede, with what the bridge read.
func inThread(text string, s, before int, ms ...engine.ContextMessage) engine.Message {
	m := from(text)
	m.Via = "slack-bridge"
	m.Context = &engine.MessageContext{At: second(s), Before: before, Messages: ms}
	return m
}

func wrote(kind string, s int, text string) engine.ContextMessage {
	return engine.ContextMessage{Author: "bob", Kind: kind, At: second(s), Text: text}
}

func person(s int, text string) engine.ContextMessage { return wrote(engine.KindPerson, s, text) }

func replied(s int, text string) engine.ContextMessage { return wrote(engine.KindAgent, s, text) }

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
	failedRead := inThread("two", 5, 0)
	failedRead.Context.Missing = []string{engine.MissingThread}
	partial := inThread("two", 9, 7, person(8, "newest"))
	partial.Context.Since = second(6)
	files := inThread("two", 5, 3)
	files.Context.Files = []string{"a.png"}
	linkedOut := inThread("two", 5, 3, linked)
	linkedOut.Context.LinkedOmitted = 4
	badLink := inThread("two", 5, 4, person(4, "more"))
	badLink.Context.Missing = []string{engine.MissingLink}
	first := inThread("one", 2, 2, root, side)

	for name, tc := range map[string]struct {
		ms   []engine.Message
		want []string
	}{
		"nothing around":                {[]engine.Message{inThread("one", 2, 0)}, []string{"none"}},
		"no context":                    {[]engine.Message{from("one")}, []string{"none"}},
		"the whole thread first":        {[]engine.Message{first}, []string{"0, root, side"}},
		"left out":                      {[]engine.Message{inThread("one", 2, 9, root, replied(1, "mine"), side)}, []string{"7, root, mine, side"}},
		"nothing new":                   {[]engine.Message{first, inThread("two", 5, 3, root, side, person(2, "one"), replied(3, "mine"))}, []string{"0, root, side", "none"}},
		"after a bridge that sent none": {[]engine.Message{from("one"), inThread("two", 5, 3, root, side, person(2, "one"), replied(3, "mine"))}, []string{"none", "0, root, side, one, mine"}},
		"side talk":                     {[]engine.Message{first, inThread("two", 5, 4, root, side, person(2, "one"), replied(3, "mine"), person(4, "new"))}, []string{"0, root, side", "0, new"}},
		"side talk left out":            {[]engine.Message{first, inThread("two", 5, 8, root, person(4, "new"))}, []string{"0, root, side", "4, new"}},
		"deleted since":                 {[]engine.Message{first, inThread("two", 5, 1, root)}, []string{"0, root, side", "none"}},
		"an edit it hasn't had":         {[]engine.Message{first, inThread("two", 5, 3, edited(root, 4), edited(side, 1))}, []string{"0, root, side", "0, root (edited)"}},
		"an edit once":                  {[]engine.Message{first, inThread("two", 5, 3, edited(root, 4)), inThread("three", 7, 4, edited(root, 4))}, []string{"0, root, side", "0, root (edited)", "none"}},
		"a new edited message":          {[]engine.Message{first, inThread("two", 5, 4, edited(person(3, "new"), 4))}, []string{"0, root, side", "0, new"}},
		"a link to something old":       {[]engine.Message{first, linkedOut}, []string{"0, root, side", "4, linked"}},
		"files":                         {[]engine.Message{first, files}, []string{"0, root, side", "0, a.png"}},
		"a failed read heals": {[]engine.Message{first, failedRead, inThread("three", 7, 5, root, side, person(2, "one"), person(4, "new"), person(5, "two"))},
			[]string{"0, root, side", "0, no thread", "0, new, two"}},
		"a failed link doesn't repeat the thread": {[]engine.Message{first, badLink, inThread("three", 7, 5, person(4, "more"), person(5, "two"))},
			[]string{"0, root, side", "0, no link, more", "none"}},
		"a read that starts too late": {[]engine.Message{first, partial, inThread("three", 10, 8, root, person(4, "gap"), person(9, "two"))},
			[]string{"0, root, side", "3, no thread, newest", "3, gap, two"}},
		// Slack delivers "one" late, after "two".
		"out of order": {[]engine.Message{inThread("two", 5, 2, root, side), first, inThread("three", 7, 3, root, side, person(5, "two"))}, []string{"0, root, side", "none", "none"}},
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
	m := engine.ContextMessage{Author: "UEVE", Kind: engine.KindUnmapped, At: second(1), Linked: engine.LinkedThread, Text: "look", Cut: true, Files: []string{"a.png"}}
	got := around(t, talkInOrder(t, replies, inThread("one", 2, 0, m))[0]).Messages
	if !reflect.DeepEqual(got, []engine.ContextMessage{m}) {
		t.Errorf("the agent got %+v, want %+v", got, m)
	}
}

// After a turn fails, the agent may not have had its context, so the next turn repeats it.
func TestAFailedTurnsContextComesAgain(t *testing.T) {
	got := talkInOrder(t, func(i int) []fakea2a.Stage {
		if i == 1 {
			return []fakea2a.Stage{{State: failed}}
		}
		return replies(i)
	}, inThread("one", 1, 0), inThread("two", 3, 2, person(1, "one"), person(2, "side")),
		inThread("three", 4, 3, person(1, "one"), person(2, "side"), person(3, "two")))
	if last := brief(around(t, got[2])); last != "0, side, two" {
		t.Errorf("the turn after the failed one got %s", last)
	}
}

// The session goes before the second message, which brings the whole thread to the new one on
// the same turn.
func TestANewSessionGetsTheWholeThread(t *testing.T) {
	thread := []engine.ContextMessage{person(0, "root"), person(1, "one"), replied(2, "mine"), person(3, "side")}
	cut := inThread("two", 4, 3, person(3, "side"))
	cut.Context.Since = second(1)
	next := append(slices.Clone(thread), person(4, "two"), person(5, "more"))
	for name, tc := range map[string]struct {
		second      engine.Message
		want, third string
	}{
		"whole":                {inThread("two", 4, 3, thread...), "0, root, one, mine, side", "0, more"},
		"read since last turn": {cut, "2, no thread, side", "0, root, one, mine, side, two, more"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(replies)
			env := newEnv(t, fake)
			say(env, time.Second, inThread("one", 1, 1, thread[0]))
			env.RegisterDelayedCallback(func() { fake.DeleteSession("ctx-0") }, time.Minute)
			say(env, 2*time.Minute, tc.second)
			say(env, 3*time.Minute, inThread("three", 6, 5, next...))
			turns := converse(t, env, engine.ConversationInput{})
			got := messages(fake)
			if len(got) != 3 || !turns[1].NewSession || turns[1].Reply == "" || turns[2].NewSession {
				t.Fatalf("the agent got %d messages, turns = %+v", len(got), turns)
			}
			if c := brief(around(t, got[1])); c != tc.want {
				t.Errorf("the new session got %s, want %s", c, tc.want)
			}
			if turns[0].MissedContext || turns[1].MissedContext != (name != "whole") || turns[2].MissedContext {
				t.Errorf("turns = %+v, want only a new session without the whole thread to say so", turns)
			}
			if third := brief(around(t, got[2])); third != tc.third {
				t.Errorf("the next turn got %s, want %s", third, tc.third)
			}
			if sessions := continued(fake); !slices.Equal(sessions, []any{"", "", "ctx-1"}) {
				t.Errorf("sessions = %v", sessions)
			}
		})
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
	say(env, time.Second, inThread("one", 2, 1, person(1, "secret")), inThread("two", 3, 1, person(1, "secret")))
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
	if next.Heard != (engine.Position{At: second(2), Before: 1}) {
		t.Errorf("the next run has heard %+v, want turn 1's place", next.Heard)
	}
}

// biggest is a message whose context takes exactly MaxContextSize, and over one byte more.
func biggest(s int) (m, over engine.Message) {
	m = inThread("go", s, 1, person(1, ""))
	b, _ := json.Marshal(m.Context)
	m.Context.Messages[0].Text = strings.Repeat("x", engine.MaxContextSize-len(b))
	over = inThread("go", s, 1, person(1, m.Context.Messages[0].Text+"x"))
	return m, over
}

// As many messages wait as may, each as big as may be, with a context as big as may be.
func TestAFullConversationCarriesItsContext(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: working, Polls: 1}, fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	say(env, time.Second, from("first"))
	full := make([]engine.Message, engine.MaxWaiting)
	for i := range full {
		full[i], _ = biggest(i + 2)
		full[i].Text = strings.Repeat("x", engine.MaxMessageSize-150)
	}
	outs := say(env, 2*time.Second, full...)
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
	if b, _ := json.Marshal(next); len(b) > engine.MaxValueBytes {
		t.Errorf("the next run's input takes %d bytes, over %d", len(b), engine.MaxValueBytes)
	}
	kept := 0
	for i, turn := range next.Turns[len(next.Turns)-engine.MaxWaiting:] {
		if turn.State != engine.TurnWaiting || turn.Text != full[i].Text {
			t.Fatalf("turn %d is %s", turn.N, turn.State)
		}
		if len(turn.Context.Messages) > 0 {
			kept++
		} else if !slices.Equal(turn.Context.Missing, []string{engine.MissingThread}) || turn.Context.Position != full[i].Context.Position {
			t.Errorf("turn %d lost its context, which says only %+v", turn.N, turn.Context)
		}
	}
	if kept != 16 {
		t.Errorf("%d turns keep their context, want the 16 that fit in 512 KiB", kept)
	}
}

func TestADroppedContextSaysWhatItHad(t *testing.T) {
	fake := fakea2a.New(replies)
	env := newEnv(t, fake)
	var ms []engine.Message
	for i := range 17 {
		m, _ := biggest(i + 2)
		ms = append(ms, m)
	}
	linked := inThread("go", 30, 17, person(1, "linked"))
	linked.Context.Messages[0].Linked = engine.LinkedMessage
	linked.Context.Files = []string{strings.Repeat("f", 1000)}
	unread := inThread("go", 31, 17)
	unread.Context.Missing, unread.Context.Files = []string{engine.MissingLink}, []string{strings.Repeat("f", 1000)}
	// The first turn starts at once, so 16 contexts wait and fill the room.
	say(env, time.Second, ms[0])
	outs := say(env, time.Second+time.Millisecond, append(ms[1:], linked, unread)...)
	converse(t, env, engine.ConversationInput{})
	allTaken(t, outs)
	got := messages(fake)
	for i := len(got) - 2; i < len(got); i++ {
		if c := around(t, got[i]); !slices.Equal(c.Missing, []string{"thread", "link", "file"}) || len(c.Messages) != 0 || len(c.Files) != 0 {
			t.Errorf("message %d has %s", i, brief(c))
		}
	}
}

func TestAContextTheConversationRefuses(t *testing.T) {
	m, over := biggest(2)
	noVia, noTime, kind, link, missing := inThread("hi", 2, 0), inThread("hi", 2, 0), inThread("hi", 2, 0, wrote("admin", 1, "x")), inThread("hi", 2, 0, person(1, "x")), inThread("hi", 2, 0)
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
	c.send(in, inThread("one", 1, 0), "m1")
	c.send(in, inThread("two", 3, 2, person(1, "one"), person(2, "side")), "m2")
	run, _ := c.conversationRun()
	if n := c.send(in, inThread("two", 3, 1, person(1, "one")), "m2"); n != 2 {
		t.Errorf("the retry is turn %d", n)
	}
	eventually(t, "the conversation to continue as new", func() bool { next, _ := c.conversationRun(); return next != run })
	if n := c.send(in, inThread("two", 3, 1, person(1, "one")), "m2"); n != 2 {
		t.Errorf("the retry after continue-as-new is turn %d", n)
	}
	c.turnDone(c.send(in, inThread("three", 5, 4, person(1, "one"), person(2, "side"), person(3, "two"), person(4, "new")), "m3"))
	got := messages(fake)
	if len(got) != 3 || brief(around(t, got[1])) != "0, side" || brief(around(t, got[2])) != "0, new" {
		t.Errorf("the agent got %q", got)
	}
}

func TestAConversationAfterAnIdleEndGetsTheWholeThread(t *testing.T) {
	c, fake := conversationWorker(t, worker.Options{}, replies)
	in := engine.ConversationInput{ConversationKey: chat, IdleTimeout: time.Second}
	c.send(in, inThread("one", 1, 1, person(0, "root")), "m1")
	eventually(t, "the conversation to end idle", func() bool {
		_, status := c.conversationRun()
		return status == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	})
	c.send(in, inThread("two", 3, 2, person(0, "root"), person(1, "one"), replied(2, "mine")), "m2")
	eventually(t, "the agent to get the second message", func() bool { return len(fake.Opens()) == 2 })
	if got := brief(around(t, messages(fake)[1])); got != "0, root, one, mine" {
		t.Errorf("the new conversation got %s", got)
	}
}
