package thread

import (
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
)

// said is a message for the run, whose texts all begin with its number.
type said struct {
	event              chat.Event
	texts              []string
	delivered, deleted bool
}

// randomThread is what people do in a thread, and what goes wrong in it, as a seed has it.
type randomThread struct {
	*world
	*rand.Rand
	all    []*said
	events []chat.Event
	big    int
	// unread says that the thread couldn't be read for a while.
	unread bool
	log    []string
}

func (r *randomThread) notef(format string, a ...any) {
	r.log = append(r.log, r.env.Now().Format("15:04:05.000 ")+fmt.Sprintf(format, a...))
}

func (r *randomThread) maybe(e chat.Event, likely float64) bool {
	if r.Float64() >= likely {
		r.notef("  the bridge doesn't deliver it")
		return false
	}
	r.deliver(e)
	r.events = append(r.events, e)
	return true
}

func (r *randomThread) writes(who chat.Person, text string, likely float64) {
	text = fmt.Sprintf("%d %s", len(r.all), text)
	e := r.Say(r.place, who, text)
	r.notef("say %d (%s), %d bytes", len(r.all), e.Message.ID, len(text))
	r.all = append(r.all, &said{event: e, texts: []string{text}, delivered: r.maybe(e, likely)})
}

// recent is mostly one of the last messages that nobody deleted, or nil.
func (r *randomThread) recent() *said {
	open := slices.DeleteFunc(slices.Clone(r.all), func(m *said) bool { return m.deleted })
	if len(open) == 0 {
		return nil
	}
	return open[len(open)-1-r.IntN(min(len(open), 6))]
}

// step is one thing that a person does or that goes wrong.
func (r *randomThread) step() {
	x := r.IntN(100)
	switch m := r.recent(); {
	case x < 40, x < 56 && r.big >= 30, m == nil:
		r.writes(alice, "small", 0.93)
	case x < 56:
		r.big++
		r.writes(bob, strings.Repeat("x", 60_000+r.IntN(140_000)), 0.93)
	case x < 60:
		r.notef("a stop or a status")
		r.maybe(r.Say(r.place, bob, []string{"stop", "status"}[r.IntN(2)]), 0.93)
	case x < 68:
		text := fmt.Sprintf("%s version %d", strings.SplitN(m.texts[0], " ", 2)[0], len(m.texts))
		m.texts = append(m.texts, text)
		r.notef("edit %s", text)
		r.maybe(r.Edit(m.event, text), 0.85)
	case x < 74:
		m.deleted = true
		r.notef("delete %s", m.event.Message.ID)
		// No service sends a message again after its deletion.
		r.events = slices.DeleteFunc(r.events, func(e chat.Event) bool { return e.Message.ID == m.event.Message.ID })
		r.maybe(r.Delete(r.place, m.event.Message.ID), 0.85)
	case x < 84:
		click := &chat.Click{Person: []chat.Person{alice, bob}[r.IntN(2)], At: r.env.Now().Add(time.Duration(r.IntN(1000)) * time.Microsecond)}
		switch r.IntN(3) {
		case 0:
			click.Action, click.Value = chat.Cancel, "nothing"
		case 1:
			click.Action, click.Value = chat.Interrupt, "1"
		default:
			click.Action, click.Answer = chat.Answer, &chat.TaskAnswer{Task: "none", Approved: true}
		}
		posts := r.Posts()
		r.notef("click %s", click.Action)
		r.maybe(chat.Event{Kind: chat.Clicked, Place: r.place, Message: posts[r.IntN(len(posts))].Message, Click: click}, 1)
	case x < 92 && len(r.events) > 0:
		e := r.events[len(r.events)-1-r.IntN(min(len(r.events), 10))]
		r.notef("%s %s comes again", e.Kind, e.Message.ID)
		r.deliver(e)
	default:
		method := []string{"ReadThread", "Mark", "Post", "Tell", "Change", "ReadRun", "Mark"}[r.IntN(7)]
		faults := make([]chattest.Fault, 1+r.IntN(2))
		for i := range faults {
			faults[i] = []chattest.Fault{chattest.Unreadable, chattest.Limited(3 * time.Second)}[r.IntN(2)]
			if method == "Post" && r.IntN(3) == 0 {
				faults[i] = chattest.Fault{Lost: true}
			}
		}
		r.notef("%s fails %d times", method, len(faults))
		r.Fail(method, faults...)
	}
}

// wrong says how what the run got and the thread posted differs from what people wrote.
func (r *randomThread) wrong() (wrong []string) {
	say := func(format string, a ...any) { wrong = append(wrong, fmt.Sprintf(format, a...)) }
	got, last := map[int]string{}, -1
	for _, text := range r.Sent(stubRun) {
		n := -1
		if _, err := fmt.Sscan(text, &n); err != nil || n < 0 {
			say("the run got %.40q, which isn't for it", text)
			continue
		}
		if n <= last && (r.all[n].delivered || !r.unread) {
			say("%d came after %d", n, last)
		}
		last, got[n] = max(last, n), text
	}
	answers := map[string]int{}
	for _, p := range r.Posts() {
		for _, id := range p.Answers {
			answers[id]++
		}
	}
	for n, m := range r.all {
		id := m.event.Message.ID
		text, ok := got[n]
		switch {
		case !ok && !m.deleted:
			say("%d is lost", n)
		case ok && !slices.Contains(m.texts, text):
			say("%d came with a text that nobody wrote: %.40q", n, text)
		case ok && !m.deleted && len(m.texts) == 1 && answers[id] != 1 || answers[id] > 1:
			say("%d has %d answers", n, answers[id])
		}
	}
	if n := r.Calls(chattest.Again); n > 0 {
		say("the run got %d messages again", n)
	}
	return wrong
}

// TestRandomThreads has the run get every message once and in the order of the chat, whatever people do and whatever
// fails for a while. KW_THREAD_SEEDS=1-500 runs those seeds.
func TestRandomThreads(t *testing.T) {
	seeds := []uint64{27, 29}
	if others := os.Getenv("KW_THREAD_SEEDS"); others != "" {
		var from, to uint64
		_, err := fmt.Sscanf(others, "%d-%d", &from, &to)
		require.NoError(t, err)
		seeds = nil
		for seed := from; seed <= to; seed++ {
			seeds = append(seeds, seed)
		}
	}
	for _, seed := range seeds {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			run := fixing()
			if seed%3 == 0 {
				run = atWork()
			}
			r := &randomThread{world: newWorld(t, run), Rand: rand.New(rand.NewPCG(seed, 7))}
			var state *State
			executions, behind := 3+r.IntN(5), 0
			for i := range executions {
				if i == 0 {
					r.writes(alice, "before the thread's workflow", 0)
					r.begins()
				} else {
					r.again(*state, time.Duration(1+r.IntN(30))*time.Second)
				}
				down := func(likely float64) (fault chattest.Fault) {
					if r.Float64() < likely {
						fault = chattest.Unreadable
					}
					return fault
				}
				inbox, chats := down(0.5), down(0.25)
				r.after(time.Second, func() {
					r.notef("== execution %d, the inbox fails: %v, reads of the thread fail: %v", i, inbox != chattest.Fault{}, chats != chattest.Fault{})
					r.Always("MessageRun", inbox)
					r.Always("ReadThread", chats)
					r.unread = r.unread || chats != chattest.Fault{}
				})
				for range 4 + r.IntN(30) {
					r.after([]time.Duration{time.Duration(1+r.IntN(3)) * time.Millisecond, time.Duration(r.IntN(20_000)) * time.Millisecond}[r.IntN(2)], r.step)
				}
				r.after(time.Duration(r.IntN(90))*time.Second, func() { r.env.SetCurrentHistoryLength(continueAfter) })
				// A thread that nobody can read keeps a long queue for as long as it has room for it.
				r.after(10*time.Minute, func() { r.Always("ReadThread", chattest.Fault{}) })
				state = r.continues()
				if state.Behind != nil {
					behind++
				}
				require.Less(t, sizeOf(Input{Carried: state}), temporalTakes)
			}
			r.again(*state, time.Second)
			r.after(time.Second, func() {
				r.Always("MessageRun", chattest.Fault{})
				r.Always("ReadThread", chattest.Fault{})
				r.writes(alice, "last", 1)
			})
			r.after(3*time.Hour, r.close)
			r.env.ExecuteWorkflow(Workflow, Input{Place: r.place})
			t.Logf("%d messages, %d of them big, %d executions, %d of them behind", len(r.all), r.big, executions+1, behind)
			require.True(t, r.env.IsWorkflowCompleted())
			require.NoError(t, r.env.GetWorkflowError())
			var last State
			require.NoError(t, r.env.GetWorkflowResult(&last))
			require.Empty(t, last.Marks)
			require.Empty(t, r.AllMarked())
			if wrong := r.wrong(); len(wrong) > 0 {
				t.Errorf("%s\nwhat happened with seed %d:\n%s", strings.Join(wrong, "\n"), seed, strings.Join(r.log, "\n"))
			}
		})
	}
}
