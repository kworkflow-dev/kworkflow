package engine

import "time"

const SettleChecks = settleChecks

const MaxValueBytes = maxValueBytes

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

func SetLaneStartTimeout(d time.Duration) func() {
	prev := laneStartOptions.ScheduleToCloseTimeout
	laneStartOptions.ScheduleToCloseTimeout = d
	return func() { laneStartOptions.ScheduleToCloseTimeout = prev }
}

var StartRun = (*Activities).startRun

const MaxBatches = maxBatches

var SendOpeningOptions = sendOpeningOptions

func SetDeliveryBudget(d time.Duration) func() {
	prev := deliveryBudget
	deliveryBudget = d
	return func() { deliveryBudget = prev }
}
