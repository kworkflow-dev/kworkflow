package chat_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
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

// wrong is a Fake that a bridge spoils in one way.
type wrong struct {
	*chattest.Fake
	settle  func() time.Duration
	post    func(ctx context.Context, call chat.PostCall, have []string) chat.Posted
	tell    func(ctx context.Context, call chat.TellCall) chat.Result
	read    func(ctx context.Context, call chat.ReadCall) chat.Thread
	say     func(place chat.Place, person chat.Person, text string) chat.Event
	start   func(ctx context.Context, call chat.StartCall) chat.Started
	message func(ctx context.Context, call chat.RunMessageCall) chat.RunMessaged
	agent   func(ctx context.Context, call chat.AgentMessageCall) chat.AgentMessaged
}

func (w *wrong) Settle() time.Duration { return w.settle() }
func (w *wrong) Post(ctx context.Context, call chat.PostCall, have []string) chat.Posted {
	return w.post(ctx, call, have)
}
func (w *wrong) Tell(ctx context.Context, call chat.TellCall) chat.Result { return w.tell(ctx, call) }
func (w *wrong) ReadThread(ctx context.Context, call chat.ReadCall) chat.Thread {
	return w.read(ctx, call)
}
func (w *wrong) Say(place chat.Place, person chat.Person, text string) chat.Event {
	return w.say(place, person, text)
}
func (w *wrong) StartRun(ctx context.Context, call chat.StartCall) chat.Started {
	return w.start(ctx, call)
}
func (w *wrong) MessageRun(ctx context.Context, call chat.RunMessageCall) chat.RunMessaged {
	return w.message(ctx, call)
}
func (w *wrong) MessageAgent(ctx context.Context, call chat.AgentMessageCall) chat.AgentMessaged {
	return w.agent(ctx, call)
}

// wrongBridges are the ways, each with the check of the suite that has to notice.
var wrongBridges = map[string]struct {
	notices string
	spoil   func(w *wrong)
}{
	"Done without IDs": {"a_post_begins_a_thread", func(w *wrong) {
		w.post = func(ctx context.Context, call chat.PostCall, have []string) chat.Posted {
			return chat.Posted{Result: w.Fake.Post(ctx, call, have).Result}
		}
	}},
	"a post without its run": {"a_post_keeps_its_marks", func(w *wrong) {
		w.post = func(ctx context.Context, call chat.PostCall, have []string) chat.Posted {
			call.Post.Run = ""
			return w.Fake.Post(ctx, call, have)
		}
	}},
	"no time to settle": {"a_try_takes_a_while_to_show", func(w *wrong) {
		w.settle = func() time.Duration { return 0 }
	}},
	"nothing is new": {"a_read_of_what_is_new", func(w *wrong) {
		w.read = func(ctx context.Context, call chat.ReadCall) chat.Thread {
			if !call.Since.IsZero() {
				return chat.Thread{Outcome: chat.Done}
			}
			return w.Fake.ReadThread(ctx, call)
		}
	}},
	"everything is new": {"a_read_of_what_is_new", func(w *wrong) {
		w.read = func(ctx context.Context, call chat.ReadCall) chat.Thread {
			call.Since = time.Time{}
			return w.Fake.ReadThread(ctx, call)
		}
	}},
	"a second start": {"a_second_try_does_nothing_twice", func(w *wrong) {
		n := 0
		w.start = func(ctx context.Context, call chat.StartCall) chat.Started {
			n++
			call.Message = fmt.Sprint(call.Message, n)
			return w.Fake.StartRun(ctx, call)
		}
	}},
	"a second message to a run": {"a_second_try_does_nothing_twice", func(w *wrong) {
		n := 0
		w.message = func(ctx context.Context, call chat.RunMessageCall) chat.RunMessaged {
			n++
			call.Message = fmt.Sprint(call.Message, n)
			return w.Fake.MessageRun(ctx, call)
		}
	}},
	"a second message to an agent": {"a_second_try_does_nothing_twice", func(w *wrong) {
		n := 0
		w.agent = func(ctx context.Context, call chat.AgentMessageCall) chat.AgentMessaged {
			n++
			call.Message = fmt.Sprint(call.Message, n)
			return w.Fake.MessageAgent(ctx, call)
		}
	}},
	"another text for an agent": {"a_second_try_does_nothing_twice", func(w *wrong) {
		w.agent = func(ctx context.Context, call chat.AgentMessageCall) chat.AgentMessaged {
			call.Text = "alice: " + call.Text
			return w.Fake.MessageAgent(ctx, call)
		}
	}},
	"a note to someone else": {"a_private_note_leaves_no_trace", func(w *wrong) {
		w.tell = func(ctx context.Context, call chat.TellCall) chat.Result {
			call.Person = "UBOB"
			return w.Fake.Tell(ctx, call)
		}
	}},
	"a late note": {"nothing_goes_out_late", func(w *wrong) {
		w.tell = func(ctx context.Context, call chat.TellCall) chat.Result {
			return w.Fake.Tell(context.WithoutCancel(ctx), call)
		}
	}},
	"the bot's mention stays": {"a_mention_of_the_bot", func(w *wrong) {
		w.say = func(place chat.Place, person chat.Person, text string) chat.Event {
			e := w.Fake.Say(place, person, text)
			e.Message.Text = text
			return e
		}
		w.read = func(ctx context.Context, call chat.ReadCall) chat.Thread {
			out := w.Fake.ReadThread(ctx, call)
			for i := range out.Messages {
				if m := &out.Messages[i]; m.Mention {
					m.Text = chattest.Bot + " " + m.Text
				}
			}
			return out
		}
	}},
	"buttons for nothing": {"a_click_has_what_the_button_is_for", func(w *wrong) {
		w.post = func(ctx context.Context, call chat.PostCall, have []string) chat.Posted {
			for i := range call.Post.Buttons {
				if b := &call.Post.Buttons[i]; b.Action != chat.Open {
					b.Value = ""
				}
			}
			return w.Fake.Post(ctx, call, have)
		}
	}},
	"buttons without their answer": {"a_click_has_what_the_button_is_for", func(w *wrong) {
		w.post = func(ctx context.Context, call chat.PostCall, have []string) chat.Posted {
			for i := range call.Post.Buttons {
				if b := &call.Post.Buttons[i]; b.Answer != nil {
					b.Answer = &chat.TaskAnswer{Task: b.Answer.Task}
				}
			}
			return w.Fake.Post(ctx, call, have)
		}
	}},
}

const spoiled = "KW_TEST_WRONG_BRIDGES"

// TestWrongBridges fails by design in the process that TestTheSuiteCatchesWrongBridges starts.
func TestWrongBridges(t *testing.T) {
	if os.Getenv(spoiled) == "" {
		t.Skip("TestTheSuiteCatchesWrongBridges runs it")
	}
	for name, tt := range wrongBridges {
		t.Run(name, func(t *testing.T) {
			chattest.Suite(t, func(*testing.T) chattest.Room {
				fake := chattest.New(time.Now)
				w := &wrong{Fake: fake, settle: fake.Settle, post: fake.Post, tell: fake.Tell, read: fake.ReadThread, say: fake.Say,
					start: fake.StartRun, message: fake.MessageRun, agent: fake.MessageAgent}
				tt.spoil(w)
				return w
			})
		})
	}
}

// TestTheSuiteCatchesWrongBridges runs the suite on bridges that are wrong in one way each.
func TestTheSuiteCatchesWrongBridges(t *testing.T) {
	run := exec.CommandContext(t.Context(), os.Args[0], "-test.run", "^TestWrongBridges$")
	run.Env = append(os.Environ(), spoiled+"=1")
	out, err := run.CombinedOutput()
	require.Error(t, err)
	for name, tt := range wrongBridges {
		require.Contains(t, string(out), "--- FAIL: TestWrongBridges/"+strings.ReplaceAll(name, " ", "_")+"/"+tt.notices+" ")
	}
}
