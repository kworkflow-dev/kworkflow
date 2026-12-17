//go:build race

package expr

import "time"

const raceEnabled = true

// The race detector slows json.encode of a 240,000-character string about 20 times.
var (
	elapsedBound  = 5 * time.Second
	envelopeBound = 5 * time.Second
)
