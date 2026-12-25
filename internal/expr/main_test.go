package expr

import (
	"os"
	"runtime"
	"runtime/debug"
	"testing"
	"time"

	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// The deadline is a minute so that a busy machine can't make an expression that should hit
// the cost limit hit the deadline first. The tests bound CPU time, not wall time. Collection
// is off below the memory limit, because on a busy machine it is half the CPU time and
// varies with the load. Coverage instrumentation of every package slows evaluation, so it
// scales those bounds.
func TestMain(m *testing.M) {
	if testing.CoverMode() != "" {
		elapsedBound *= 4
		envelopeBound *= 4
	}
	EvalTimeout = time.Minute
	if !raceEnabled {
		debug.SetGCPercent(-1)
		debug.SetMemoryLimit(1 << 30)
	}
	os.Exit(m.Run())
}

// cpuStart collects first, so that a collection forced by the memory limit doesn't land in
// the measured work.
func cpuStart() time.Duration {
	runtime.GC()
	return testutil.CPUTime()
}
