package thread

import (
	"cmp"
	"maps"
	"net/url"
	"slices"
	"strings"

	enumspb "go.temporal.io/api/enums/v1"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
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
// the run's data or the cluster, so the thread never has it (TestAFailedRunHidesItsError).
var failureReasons = map[string]string{
	engine.ErrAgentFailed:         "I broke off before the end, and some of the work may already be done",
	engine.ErrSessionLost:         "I lost track of my work before the end, and some of the work may already be done",
	engine.ErrConversationLost:    "I lost track of my earlier work, so I couldn't go on from there",
	engine.ErrSessionLocked:       "the answer I was waiting for didn't get through to me",
	engine.ErrSessionBusy:         "I seemed to be busy with something else, and some of the work may already be done",
	engine.ErrTimedOut:            "I ran out of time, and some of the work may already be done",
	engine.ErrNoPolicy:            "I needed an answer from a person, but the workflow doesn't say who may give it",
	engine.ErrNested:              "I needed something that nobody can give me here",
	engine.ErrUnanswerable:        "I needed something that nobody can give me here",
	engine.ErrRequestChanged:      "what I asked for changed before the answer reached me",
	engine.ErrTaskEnded:           "I had stopped before the answer reached me",
	engine.ErrOpeningRefused:      "I couldn't start on it properly, and some of the work may already be done",
	engine.ErrForwardsToken:       "I'm not set up safely for this",
	engine.ErrTooManyItems:        "there were too many items to go through",
	engine.ErrInitiatorUnmapped:   "whoever started this may not answer it, and I can't tell who that is",
	engine.ErrOutputTooLarge:      "what I wrote was too long to keep",
	engine.ErrInputTooLarge:       "there was more input than I can take in",
	engine.ErrResultTooLarge:      "the results were too large to keep",
	engine.ErrCallRefused:         "the workflow that started this isn't allowed to",
	engine.ErrRunTooLarge:         "this has grown too big for me to go on, and the rest needs a fresh start",
	engine.ErrWorkflowUnavailable: "the workflow can't be read or has a mistake in it",
	engine.ErrCalledRunFailed:     "another workflow I started didn't finish, and its own run says why",
	engine.ErrCallConflict:        "another workflow I needed had already been started",
	engine.ErrExpression:          "a value I needed was missing or unusable, and an earlier step may have left it out",
}

// ending is the line that says how a closed run ended. rejecters are who said no in the chat, by task,
// and stopper is who stopped the run there.
func ending(run inbox.RunDetail, rejecters map[string]string, stopper string) line {
	step, who, outcome := run.FailedStep, "", ""
	switch {
	case run.Declined && len(run.Decisions) > 0:
		last := run.Decisions[len(run.Decisions)-1]
		step, who, outcome = last.Step, rejecters[last.Task], last.Outcome
	case run.FailureType == engine.ErrRejected:
		outcome = engine.OutcomeRejected
		tasks := slices.DeleteFunc(slices.Sorted(maps.Keys(rejecters)), func(task string) bool { return !failedAt(run, task) })
		if len(tasks) == 1 {
			who = rejecters[tasks[0]]
		}
	case run.FailureType == engine.ErrHumanDeadline:
		outcome = engine.OutcomeTimedOut
	}
	name := strong(named(run.Descriptions, step))
	switch {
	case outcome == engine.OutcomeTimedOut:
		return line{raw("Nobody answered "), name, raw(" in time, so I've stopped.")}
	case outcome == engine.OutcomeRejected && who != "":
		return line{person(who), raw(" said no to "), name, raw(", so I've stopped.")}
	case outcome == engine.OutcomeRejected:
		return line{raw("The answer to "), name, raw(" was no, so I've stopped.")}
	case run.Declined:
		return words("This wasn't approved, so I've stopped.")
	case engine.ExecutionStatus(run.Status) == statusCanceled && stopper != "":
		return line{raw("I've stopped, as "), person(stopper), raw(" asked.")}
	case run.Status != statusFailed:
		return words(cmp.Or(endings[engine.ExecutionStatus(run.Status)], "I've stopped."))
	}
	const details = "The run ID at the end of this thread's first message has the details."
	if run.FailureType == engine.ErrMaxVisits {
		return line{raw("I've tried "), name, raw(" as many times as I'm allowed, so I've stopped. " + details)}
	}
	out := words("I couldn't finish")
	if step != "" {
		out = append(out, raw(" "), name)
	}
	return append(out, raw(": "+cmp.Or(failureReasons[run.FailureType], unknownFailure)+". I've stopped. "+details))
}

// failedAt says whether the step that failed run opened task. It is false for a forEach item's
// task, because the run doesn't say which item failed it (TestAFailedItemNamesNobody).
func failedAt(run inbox.RunDetail, task string) bool {
	return run.FailedStep != "" && strings.HasPrefix(task, run.ID+"/s/"+run.FailedStep+"/")
}

// from is the line that names the step a quoted report is of.
func from(descriptions map[string]string, step string) line {
	return line{raw("From "), strong(named(descriptions, step)), raw(":")}
}

const closedKey = "closed"

// endMark is Passed for a run that people stopped, by a no or a cancel.
func endMark(run inbox.RunDetail) chat.Mark {
	switch last := len(run.Decisions) - 1; {
	case finished(run):
		return chat.Did
	case run.Declined && last >= 0 && run.Decisions[last].Outcome == engine.OutcomeTimedOut:
		return chat.Failed
	case run.Declined, run.FailureType == engine.ErrRejected, engine.ExecutionStatus(run.Status) == statusCanceled:
		return chat.Passed
	}
	return chat.Failed
}

// closingPost is how, which says how run ended, then what the Workflow says the run leaves. It quotes
// no report that told has.
func closingPost(run inbox.RunDetail, how line, told map[string]bool) post {
	p := linePost(closedKey, marked(endMark(run), how))
	if run.Result == nil {
		return p
	}
	if run.Result.Text != "" {
		p.Parts = append(p.Parts, chat.Part{Typed: run.Result.Text})
	}
	if s := stepOf(run.Steps, func(s engine.StepState) bool { return s.Name == run.Result.Quote && s.Report != "" }); s != nil {
		if p.says = []string{cameOut(s.Visit())}; !told[p.says[0]] {
			p.Parts = append(p.Parts, quoted(from(run.Descriptions, s.Name), s.Report)...)
		}
	}
	for _, l := range run.Result.Links {
		p.Buttons = append(p.Buttons, chat.Button{Action: chat.Open, Label: opens(l), Value: l.URL})
	}
	return p
}

// maxButton is the longest label of a button that opens a page.
const maxButton = 75

// opens is what the button of l says: the author's words and the host that l goes to. A host too
// long for the button loses its start, because its end says whose it is.
func opens(l ir.Link) string {
	u, err := url.Parse(l.URL)
	if err != nil {
		return l.Text
	}
	label, host := l.Text+" · ", []rune(u.Host)
	if room := maxButton - len([]rune(label)); len(host) > room {
		host = append([]rune("…"), host[len(host)-room+1:]...)
	}
	return label + string(host)
}
