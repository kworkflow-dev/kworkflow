package expr

import (
	"os"
	"testing"
)

// Coverage instrumentation of every package slows evaluation enough that an expression the
// tests expect to hit the cost limit would hit the deadline first.
func TestMain(m *testing.M) {
	if testing.CoverMode() != "" {
		elapsedBound *= 4
		envelopeBound *= 4
	}
	EvalTimeout = elapsedBound
	os.Exit(m.Run())
}
