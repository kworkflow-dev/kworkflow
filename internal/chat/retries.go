package chat

import (
	"strconv"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// These are the words for a step whose agent failed and starts again, in the threads of the workflow and of the bridge.
const (
	// TriesAgain goes before the step's name in a run's first message, and TryingAgain after it in the checklist.
	TriesAgain  = "Trying again after a failure: "
	TryingAgain = "trying again"
	// EndsLast goes before the step's name in a run's first message, and EndingLast after it in the checklist,
	// while the step makes sure that its last agent has stopped.
	EndsLast   = "Making sure the last attempt has stopped: "
	EndingLast = "making sure the last attempt has stopped"
	// EndsLastNow ends the answer to a person who asks or writes meanwhile.
	EndsLastNow = ". I'm making sure the last attempt has stopped before I go on."
	// TriesSoon ends the answer to a person who asks or writes meanwhile.
	TriesSoon = ". That failed, and I'll try again soon."
)

// PartsTryAgain says how many branches or items of a step try again, and when the first does.
func PartsTryAgain(r engine.Retries) []Piece {
	parts := "1 part"
	if r.Count != 1 {
		parts = strconv.Itoa(r.Count) + " parts"
	}
	return []Piece{{Text: ", trying " + parts + " again from "}, {At: r.Next}}
}
