package engine

import "time"

// bounds are how long the workflows and activities of a worker wait. Each worker has its own, so that a test can
// shorten them for the workers that it starts.
type bounds struct {
	// Load is how long a called run tries to read and compile its Workflow.
	Load time.Duration
	// Cancel is how long a cancelled call waits for its run to close. A run that fails its
	// workflow tasks, such as one a new release can't replay, stays open
	// (TestACancelDoesNotWaitForAStuckCall).
	Cancel time.Duration
	// Backstop is how far past the step's timeout Temporal ends a called run that didn't end
	// itself (TestAStuckCallTimesOut).
	Backstop time.Duration
	// Delivery is how long DeliverAnswer tries.
	Delivery time.Duration
	// LaneStart is how long a lane tries to start a run before it holds the key until a check.
	LaneStart time.Duration
	// LaneCheck is how often a lane asks Temporal whether its run has closed without
	// saying so. A terminated run never says.
	LaneCheck time.Duration
	// LaneLinger is how long an idle lane waits for a retried StartRuns to deliver an event
	// again: the dispatch's retry window, with slack for a Signal-With-Start sent just before
	// the window ends to land, since Temporal cancels the attempt but not the request.
	LaneLinger time.Duration
}

func productBounds() bounds {
	return bounds{
		Load:       time.Hour,
		Cancel:     10 * time.Minute,
		Backstop:   30 * time.Minute,
		Delivery:   30 * time.Minute,
		LaneStart:  5 * time.Minute,
		LaneCheck:  15 * time.Minute,
		LaneLinger: startRunOptions.ScheduleToCloseTimeout + startRunOptions.StartToCloseTimeout,
	}
}

// within is the bounds of a's worker.
func (a *Activities) within() bounds {
	if a == nil || a.bounds == nil {
		return productBounds()
	}
	return *a.bounds
}
