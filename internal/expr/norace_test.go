//go:build !race

package expr

import "time"

const raceEnabled = false

var (
	elapsedBound  = time.Second
	envelopeBound = 250 * time.Millisecond
)
