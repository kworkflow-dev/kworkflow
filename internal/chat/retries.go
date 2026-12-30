package chat

// These are the words for a step whose agent failed and starts again, in the threads of the workflow and of the bridge.
const (
	// TriesAgain goes before the step's name in the bridge's first message of a run, and TryingAgain after it in the
	// checklist.
	TriesAgain  = "Trying again after a failure: "
	TryingAgain = "trying again"
	// EndsLast goes before the step's name in the bridge's first message of a run, and EndingLast after it in the checklist,
	// while the step makes sure that its last agent has stopped.
	EndsLast   = "Wrapping up my last try: "
	EndingLast = "wrapping up my last try"
	// EndsLastNow ends the answer to a person who asks or writes meanwhile.
	EndsLastNow = ". I'm wrapping up my last try before I go on."
	// TriesSoon ends the answer to a person who asks or writes meanwhile.
	TriesSoon = ". That failed, and I'll try again soon."
)
