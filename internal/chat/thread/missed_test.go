package thread

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// TestWhatNobodyDelivered has a thread look for a reply that no event brought. Until a read works the thread stays,
// also when its run is over, but not for a chat service that refuses the read.
func TestWhatNobodyDelivered(t *testing.T) {
	for name, tt := range map[string]struct {
		fault chattest.Fault
		sent  []string
	}{
		"the thread is there":  {chattest.Fault{}, []string{"use a channel"}},
		"nobody can read it":   {chattest.Unreadable, nil},
		"the bot may not read": {chattest.Refused, nil},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, fixing())
			w.begins()
			w.then(func() {
				w.Say(w.place, alice, "use a channel")
				w.Always("ReadThread", tt.fault)
				w.env.SignalWorkflow(missedSignal, nil)
			})
			w.then(func() { require.Equal(t, tt.sent, w.Sent(stubRun)) })
			w.then(w.close)
			// The clock stops when the workflow ends, and this doesn't run then.
			waits := false
			w.after(time.Hour, func() { waits = true; w.Always("ReadThread", chattest.Fault{}) })
			w.lives()
			require.Equal(t, tt.fault == chattest.Unreadable, waits)
		})
	}
}

// TestAThreadThatEndedIsReadForADay finds a reply to an agent whose thread ended, and leaves alone the threads of
// other channels and one that nobody wrote in for a day.
func TestAThreadThatEndedIsReadForADay(t *testing.T) {
	s := newTalkService(t)
	s.channel.Workspace = "T" + s.Queue
	e := s.write(s.channel, alice, bot+"why is it red?")
	s.answers(e.Place, 1, "The budget test fails.")
	s.ends(e.Place)
	old := e.Place
	old.Thread += "9"
	run, err := s.Client.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: old.ThreadID(), TaskQueue: s.Queue}, WorkflowName,
		Input{Place: old, Carried: &State{Rooted: true, Latest: time.Now().Add(-keepFor - time.Minute)}})
	require.NoError(t, err)
	require.NoError(t, run.Get(t.Context(), nil))

	s.Say(e.Place, alice, "and now?")
	missed := func(serves bool) (asked int) {
		look, err := s.Missed(t.Context(), s.channel.Service, s.channel.Workspace, nil, func(p chat.Place, direct bool) bool {
			require.Equal(t, s.channel.Channel, p.Channel)
			require.False(t, direct)
			return serves
		})
		require.NoError(t, err)
		require.Empty(t, look.Left)
		return look.Asked
	}
	require.Zero(t, missed(false))
	s.eventually(func() bool { return missed(true) == 1 })
	s.eventually(func() bool { return len(s.Asked()) == 2 })
	s.answers(e.Place, 2, "Green.")
	s.ends(e.Place)
	require.Equal(t, run.GetRunID(), s.runID(old), "the old thread began anew")
	require.Len(t, s.Asked(), 2)
}

// missedBy counts how often the thread at place was asked to look for what nobody delivered.
func (s *service) missedBy(place chat.Place) (n int) {
	s.t.Helper()
	history := s.Client.GetWorkflowHistory(s.t.Context(), place.ThreadID(), "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for history.HasNext() {
		e, err := history.Next()
		require.NoError(s.t, err)
		if e.GetWorkflowExecutionSignaledEventAttributes().GetSignalName() == missedSignal {
			n++
		}
	}
	return n
}

// TestAFullThreadHoldsUpNoOther has one thread that takes no more for now. The next look asks only that one, and none that
// Temporal has no more.
func TestAFullThreadHoldsUpNoOther(t *testing.T) {
	s := newIdleService(t, 0)
	s.channel.Workspace = "T" + s.Queue
	full := s.write(s.channel, alice, bot+"why is it red?").Place
	s.fill(full, "a")
	other := s.write(s.channel, alice, bot+"and this?").Place
	all := func(chat.Place, bool) bool { return true }
	look := func(only ...string) Look {
		out, err := s.Missed(t.Context(), s.channel.Service, s.channel.Workspace, only, all)
		require.NoError(t, err)
		return out
	}
	var first Look
	s.eventually(func() bool { first = look(); return first.Asked == 1 && len(first.Left) == 1 })
	require.Equal(t, []string{full.ThreadID()}, first.Left)
	require.ErrorIs(t, first.Why, ErrFull)
	asked := s.missedBy(other)
	require.Equal(t, first.Left, look(first.Left...).Left)
	gone, elsewhere := full, s.channel
	gone.Thread += "9"
	elsewhere.Workspace += "-other"
	elsewhere = s.write(elsewhere, alice, bot+"and here?").Place
	require.Equal(t, Look{}, look(gone.ThreadID(), elsewhere.ThreadID(), "none"))
	require.Equal(t, asked, s.missedBy(other), "a thread was asked again for another")
}

// TestALookThatIsCutShort leaves the threads that it had no time for, and the next look asks each of them once.
func TestALookThatIsCutShort(t *testing.T) {
	s := newIdleService(t, 0)
	s.channel.Workspace = "T" + s.Queue
	var places []chat.Place
	for range 3 * missedAtOnce {
		places = append(places, s.write(s.channel, alice, bot+"why is it red?").Place)
	}
	s.eventually(func() bool {
		look, err := s.Missed(t.Context(), s.channel.Service, s.channel.Workspace, nil, func(chat.Place, bool) bool { return false })
		require.NoError(t, err)
		found, err := engine.Executions(t.Context(), s.Client, fmt.Sprintf("WorkflowId STARTS_WITH 'chat/%s/%s'", s.channel.Service, s.channel.Workspace))
		return err == nil && look.Asked == 0 && len(found) == len(places)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var n atomic.Int64
	first, err := s.Missed(ctx, s.channel.Service, s.channel.Workspace, nil, func(chat.Place, bool) bool {
		if n.Add(1) > missedAtOnce {
			cancel()
		}
		return true
	})
	require.NoError(t, err)
	require.NotEmpty(t, first.Left)
	require.Equal(t, len(places), first.Asked+len(first.Left))
	second, err := s.Missed(t.Context(), s.channel.Service, s.channel.Workspace, first.Left, func(chat.Place, bool) bool { return true })
	require.NoError(t, err)
	require.Equal(t, Look{Asked: len(first.Left)}, second)
	for _, p := range places {
		if !slices.Contains(first.Left, p.ThreadID()) {
			require.Equal(t, 1, s.missedBy(p))
		}
		require.Positive(t, s.missedBy(p))
	}
}
