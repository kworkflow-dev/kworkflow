package slackbridge

import (
	enumspb "go.temporal.io/api/enums/v1"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// endings say how a run ended that nobody's answer ended, by its status.
var endings = map[engine.ExecutionStatus]string{
	engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED):  "I've finished.",
	engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED):   "This was canceled, so I've stopped.",
	engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED): "This was shut down before I could finish.",
	engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT):  "I ran out of time before I could finish.",
}

var statusFailed = string(engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_FAILED))

// unknownFailure is the reason for a failure that failureReasons lacks.
const unknownFailure = "something went wrong that I can't explain here. An operator can look it up by the run ID"

// failureReasons say why a run failed, by the failure's type. The failure's own text can quote
// the run's data or the cluster, so the thread never has it, as TestAFailedRunHidesItsError
// shows.
var failureReasons = map[string]string{
	engine.ErrAgentFailed:         "the agent stopped before sending its reply",
	engine.ErrSessionLost:         "the agent's conversation was gone before it replied",
	engine.ErrConversationLost:    "the agent's earlier conversation is gone, so it couldn't go on from there",
	engine.ErrSessionLocked:       "the agent couldn't take the answer it was waiting for",
	engine.ErrSessionBusy:         "the agent was still busy with something else in the same conversation",
	engine.ErrTimedOut:            "it ran out of time",
	engine.ErrNoPolicy:            "the agent needed an answer from a person, but the workflow doesn't say who may give it",
	engine.ErrNested:              "the agent asked for something nobody can answer here",
	engine.ErrUnanswerable:        "the agent asked for something nobody can answer here",
	engine.ErrRequestChanged:      "what the agent asked for changed before the answer reached it",
	engine.ErrTaskEnded:           "the agent stopped before the answer reached it",
	engine.ErrOpeningRefused:      "the agent didn't accept the request",
	engine.ErrForwardsToken:       "the agent isn't set up to take this request",
	engine.ErrTooManyItems:        "there were too many items to go through",
	engine.ErrMaxVisits:           "it already ran as many times as it may",
	engine.ErrInitiatorUnmapped:   "whoever started this may not answer it, and I can't tell who that is",
	engine.ErrOutputTooLarge:      "the agent's message was too long to keep",
	engine.ErrInputTooLarge:       "there was more input than I can pass on",
	engine.ErrResultTooLarge:      "the results were too large to keep",
	engine.ErrCallRefused:         "kworkflow didn't allow the next part to start",
	engine.ErrWorkflowUnavailable: "the workflow can't be read or has a mistake in it",
	engine.ErrCalledRunFailed:     "another workflow it started didn't finish",
	engine.ErrCallConflict:        "another workflow it needed had already been started",
	engine.ErrExpression:          "something in the workflow itself didn't work",
}
