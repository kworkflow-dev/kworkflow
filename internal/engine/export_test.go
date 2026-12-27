package engine

import (
	"sync"
	"testing"
	"time"
)

const SettleChecks, SettleInterval = settleChecks, settleInterval

const JoinFor = joinFor

const MaxValueBytes = maxValueBytes

var Checklist = checklist

var Describe, MaxStateSteps, Deliveries = describe, maxStateSteps, deliveries

// BeganAgain is s with a turn that began at a time.
func BeganAgain(s StepState, at time.Time) StepState {
	s.turnSince = at
	return s
}

var Address = address

var RunCheckInterval, LaneLinger = runCheckInterval, laneLinger

func SetRunCheckInterval(d time.Duration) func() {
	prev := runCheckInterval
	runCheckInterval = d
	return func() { runCheckInterval = prev }
}

func SetLaneLinger(d time.Duration) func() {
	prev := laneLinger
	laneLinger = d
	return func() { laneLinger = prev }
}

const LateCloseCheck = lateCloseCheck

var LaneStartTimeout, StartRunTimeout = laneStartOptions.ScheduleToCloseTimeout, startRunOptions.ScheduleToCloseTimeout

func ShareLaneStartTimeout(t *testing.T, d time.Duration) {
	share(t, &laneStartOptions.ScheduleToCloseTimeout, d)
}

type sharedSetting struct {
	tests int
	prev  time.Duration
}

var (
	sharedMu sync.Mutex
	shared   = map[*time.Duration]*sharedSetting{}
)

// share sets a package setting for parallel tests that need the same value, and the last of
// them to end restores it. A parallel test whose worker reads the setting must share it too.
func share(t *testing.T, setting *time.Duration, d time.Duration) {
	t.Helper()
	sharedMu.Lock()
	defer sharedMu.Unlock()
	s := shared[setting]
	if s == nil {
		s = &sharedSetting{prev: *setting}
		shared[setting] = s
		*setting = d
	}
	if *setting != d {
		t.Fatalf("a parallel test set this to %s, want %s", *setting, d)
	}
	s.tests++
	t.Cleanup(func() {
		sharedMu.Lock()
		defer sharedMu.Unlock()
		if s.tests--; s.tests == 0 {
			*setting = s.prev
			delete(shared, setting)
		}
	})
}

var StartTarget = (*Activities).startRun

const MaxBatches = maxBatches

var SendOpeningOptions = sendOpeningOptions

func SetDeliveryBudget(d time.Duration) func() {
	prev := deliveryBudget
	deliveryBudget = d
	return func() { deliveryBudget = prev }
}

const MaxTreeRuns, MaxCallOutput = maxTreeRuns, maxCallOutput

func ShareCalls(size, events, together, n int) (maxInput, maxOutput int, refused error) {
	c := shareCalls(size, events, together, n)
	return c.maxInput, c.maxOutput, c.refused
}

// ShareCallBounds shortens how long a called run loads and how long its caller waits for one
// that can't run.
func ShareCallBounds(t *testing.T, load, cancel, stuck time.Duration) {
	share(t, &loadBound, load)
	share(t, &cancelBound, cancel)
	share(t, &backstop, stuck)
}

var KnownFailure = knownFailure
