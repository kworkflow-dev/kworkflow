package engine

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestAPostTakesWhatItsAuthorWritesWithinAMinute of the post's first event, whichever of the two the run heard of first,
// and takes nothing from another author.
func TestAPostTakesWhatItsAuthorWritesWithinAMinute(t *testing.T) {
	at := time.Date(2030, 1, 1, 8, 0, 0, 0, time.UTC)
	post := ShownPost{Events: []ShownEvent{{Author: "alice"}}, group: "r", began: at}
	s := &shows{}
	for name, tt := range map[string]struct {
		author string
		group  string
		at     time.Time
		want   bool
	}{
		"the same author, soon after":  {"alice", "r", at.Add(maxJoin), true},
		"the same author, before":      {"alice", "r", at.Add(-maxJoin), true},
		"the same author, later":       {"alice", "r", at.Add(maxJoin + time.Second), false},
		"the same author, long before": {"alice", "r", at.Add(-maxJoin - time.Second), false},
		"another author":               {"bob", "r", at, false},
		"another group":                {"alice", "s", at, false},
		"no group":                     {"alice", "", at, false},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tt.want, s.joins(post, ShownEvent{Author: tt.author, accepted: tt.at}, tt.group))
		})
	}
	nobody := ShownPost{Events: []ShownEvent{{}}, group: "ci", began: at}
	require.True(t, s.joins(nobody, ShownEvent{accepted: at.Add(time.Hour)}, "ci"), "events that nobody wrote join at any time")
}
