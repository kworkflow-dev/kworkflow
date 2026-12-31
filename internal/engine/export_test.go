package engine

import "time"

const JoinFor = joinFor

const MaxValueBytes = maxValueBytes

var Checklist = checklist

var Describe, MaxStateSteps = describe, maxStateSteps

// BeganAgain is s with a turn that began at a time.
func BeganAgain(s StepState, at time.Time) StepState {
	s.turnSince = at
	return s
}

var Address, EvalShows = address, evalShows

const LateCloseCheck = lateCloseCheck

type Bounds = bounds

var ProductBounds = productBounds

var (
	RunCheckInterval, LaneLinger      = productBounds().LaneCheck, productBounds().LaneLinger
	LaneStartTimeout, StartRunTimeout = productBounds().LaneStart, startRunOptions.ScheduleToCloseTimeout
)

// Within gives a, and the worker that it is registered on, bounds of their own.
func Within(a *Activities, b Bounds) *Activities {
	a.bounds = &b
	return a
}

var StartTarget = (*Activities).startRun

const MaxBatches = maxBatches

var SendOpeningOptions = sendOpeningOptions

const MaxTreeRuns, MaxCallOutput = maxTreeRuns, maxCallOutput

func ShareCalls(size, events, n int) (maxInput, maxOutput int, refused error) {
	c := shareCalls(size, events, n)
	return c.maxInput, c.maxOutput, c.refused
}

var KnownFailure = knownFailure

var TaskText = taskText
