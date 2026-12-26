package slackbridge

import (
	enumspb "go.temporal.io/api/enums/v1"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// endings say how a run ended that nobody's answer ended, by its status.
var endings = map[engine.ExecutionStatus]string{
	engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED):  "I'm done.",
	engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED):   "This was canceled, so I've stopped.",
	engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED): "This was shut down before I could finish.",
	engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT):  "I ran out of time before I could finish.",
}

var (
	statusFailed    = string(engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_FAILED))
	statusCompleted = string(engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED))
	statusCanceled  = engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED)
)

// wentWrongAs says whether a run that closed with status neither completed nor was canceled.
func wentWrongAs(status engine.ExecutionStatus) bool {
	return status != engine.ExecutionRunning && string(status) != statusCompleted && status != statusCanceled
}

// unknownFailure is the reason for a failure that failureReasons lacks.
const unknownFailure = "something went wrong that I can't explain here"

// failureReasons say why a run failed, by the failure's type. The failure's own text can quote
// the run's data or the cluster, so the thread never has it, as TestAFailedRunHidesItsError
// shows.
var failureReasons = map[string]string{
	engine.ErrAgentFailed:         "I didn't get the agent's full reply, and some of the work may already be done",
	engine.ErrSessionLost:         "the agent's conversation was gone before I got its full reply, and some of the work may already be done",
	engine.ErrConversationLost:    "the agent's earlier conversation is gone, so it couldn't go on from there",
	engine.ErrSessionLocked:       "the agent couldn't take the answer it was waiting for",
	engine.ErrSessionBusy:         "the agent seemed too busy to take my message, and some of the work may already be done",
	engine.ErrTimedOut:            "I ran out of time, and some of the work may already be done",
	engine.ErrNoPolicy:            "the agent needed an answer from a person, but the workflow doesn't say who may give it",
	engine.ErrNested:              "the agent asked for something nobody can answer here",
	engine.ErrUnanswerable:        "the agent asked for something nobody can answer here",
	engine.ErrRequestChanged:      "what the agent asked for changed before the answer reached it",
	engine.ErrTaskEnded:           "the agent stopped before the answer reached it",
	engine.ErrOpeningRefused:      "the agent didn't take my message, and some of the work may already be done",
	engine.ErrForwardsToken:       "it isn't safe for me to send the agent anything, the way it's set up",
	engine.ErrTooManyItems:        "there were too many items to go through",
	engine.ErrInitiatorUnmapped:   "whoever started this may not answer it, and I can't tell who that is",
	engine.ErrOutputTooLarge:      "the agent's message was too long to keep",
	engine.ErrInputTooLarge:       "there was more input than I can pass on",
	engine.ErrResultTooLarge:      "the results were too large to keep",
	engine.ErrCallRefused:         "the workflow that started this isn't allowed to",
	engine.ErrRunTooLarge:         "this has grown too big for me to go on, and the rest needs a fresh start",
	engine.ErrWorkflowUnavailable: "the workflow can't be read or has a mistake in it",
	engine.ErrCalledRunFailed:     "another workflow I started didn't finish, and its own run says why",
	engine.ErrCallConflict:        "another workflow I needed had already been started",
	engine.ErrExpression:          "a value I needed was missing or unusable, and an earlier step may have left it out",
}
