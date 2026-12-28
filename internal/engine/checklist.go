package engine

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// StepState is where one top-level step or stage of a run is, in the run's current round. When
// a run returns to a stage, the steps that ran since are pending again and keep Times.
type StepState struct {
	Name string      `json:"name"`
	Kind ir.StepKind `json:"kind"`
	// Status is running from when the step's if held until the step ended.
	Status StepStatus `json:"status"`
	// Times is how many times the step has started. A skip isn't one.
	Times int `json:"times,omitempty"`
	// Since is when the step last started, Until when an approval or a waitEvent that runs gives
	// up, and Ended when the step ended in this round.
	Since *time.Time `json:"since,omitempty"`
	Until *time.Time `json:"until,omitempty"`
	Ended *time.Time `json:"ended,omitempty"`
	// Agents is how many agents work on the step now. ReadRun counts one that waits for a
	// person, and Asked takes it off.
	Agents int `json:"agents,omitempty"`
	// Ending is how many agents of failed attempts and turns the step makes sure have stopped, before it goes on.
	Ending int `json:"ending,omitempty"`
	// Retries are the agents that failed and start again after a wait.
	Retries *Retries `json:"retries,omitempty"`
	// ToolCalls are those of the agents at work. Only ReadToolCalls sets it.
	ToolCalls *ToolCalls `json:"toolCalls,omitempty"`
	// Of is how many branches or items a parallel or a forEach has, Done how many of them ended
	// well and Failed how many failed.
	Of     int `json:"of,omitempty"`
	Done   int `json:"done,omitempty"`
	Failed int `json:"failed,omitempty"`
	// MessagesTo is the stage whose agent gets a message to the run that comes while this step runs, or "". A
	// step that isn't an approval or a wait ends first, and when the next stage takes messages, that one gets it.
	MessagesTo string `json:"messagesTo,omitempty"`
	// TakesMessages says that a message to the run goes to this step's agent when its turn ends,
	// if that is before messagesUntil.
	TakesMessages bool `json:"takesMessages,omitempty"`
	messagesUntil time.Time
	// turnSince is when the turn of an agent step's agent began, as ReadToolCalls read it.
	turnSince time.Time
	// Back is set on a stage that the run returned to from a later one.
	Back *Return `json:"back,omitempty"`
	// Report is what the step's Workflow says came out of its latest visit in this round, on one
	// line. Return has the report of the step the run came back from.
	Report string `json:"report,omitempty"`
	// Asks is what a person can do while a waitEvent waits, from its Workflow, on one line.
	Asks string `json:"asks,omitempty"`
	// Now is what a waitEvent waits for now, from its Workflow, on one line. While it has a text, Asks is empty.
	Now string `json:"now,omitempty"`
	// Asked is when Asks got its text, if that was after the step started.
	Asked *time.Time `json:"asked,omitempty"`
	// Unlisted says that conversation.checklist is set and leaves the step out.
	Unlisted bool `json:"unlisted,omitempty"`
}

// Retries is how many agents of a step wait to start again after a failure, and when the next does.
type Retries struct {
	Count int       `json:"count"`
	Next  time.Time `json:"next"`
}

// Visit names the step's latest start, such as "approve_plan/2".
func (s *StepState) Visit() string { return fmt.Sprintf("%s/%d", s.Name, s.Times) }

// EndsOnMessage says that a message to the run ends s at once: an open approval or a wait of a run with
// MessagesTo.
func (s *StepState) EndsOnMessage() bool {
	return s != nil && s.MessagesTo != "" && (s.Kind == ir.KindApproval || s.Kind == ir.KindWaitEvent)
}

// AsksSomeone says whether s waits for a person: an approval, a waitEvent with asks, or an agent whose
// question is open.
func (s *StepState) AsksSomeone() bool {
	return s.Asks != "" || s.Kind == ir.KindApproval || s.Kind == ir.KindAgent && s.Agents == 0 && s.Ending == 0 && s.Retries == nil
}

// EndsLast says whether s makes sure that its last agent has stopped.
func (s *StepState) EndsLast() bool { return s.Kind == ir.KindAgent && s.Ending > 0 }

// TriesAgain says whether s waits after its agent failed, to start it again.
func (s *StepState) TriesAgain() bool { return s.Kind == ir.KindAgent && s.Retries != nil }

// Ordinal is n as in "2nd".
func Ordinal(n int) string {
	suffix := "th"
	if n%100 < 11 || n%100 > 13 {
		switch n % 10 {
		case 1:
			suffix = "st"
		case 2:
			suffix = "nd"
		case 3:
			suffix = "rd"
		}
	}
	return strconv.Itoa(n) + suffix
}

// Return is the step that ended before a run returned to an earlier one, and how it ended. A
// step that ended well counts only when it is listed. A waitEvent that gave up doesn't count,
// unless its author reports on that or it asked a person. Visit, Failed and Of are as in StepState.
type Return struct {
	From   string     `json:"from"`
	Visit  string     `json:"visit"`
	Status StepStatus `json:"status"`
	Failed int        `json:"failed,omitempty"`
	Of     int        `json:"of,omitempty"`
	Report string     `json:"report,omitempty"`
}

// checklist is the run's steps in the order of def's Checklist, then the rest. The rest of a
// graph's stages are in the order of stageOrder.
func checklist(def *ir.Definition) []StepState {
	steps := def.Steps
	if len(def.Stages) > 0 {
		steps = stageOrder(def)
	}
	place := func(s ir.Step) int {
		if i := slices.Index(def.Checklist, s.Name); i >= 0 {
			return i
		}
		return len(def.Checklist)
	}
	steps = slices.Clone(steps)
	slices.SortStableFunc(steps, func(a, b ir.Step) int { return place(a) - place(b) })
	rows := make([]StepState, len(steps))
	for i, s := range steps {
		rows[i] = StepState{Name: s.Name, Kind: s.Kind, Status: StatusPending, Unlisted: len(def.Checklist) > 0 && place(s) == len(def.Checklist)}
	}
	return rows
}

// stageOrder puts each stage after the stages that lead to it, loops aside. Of the stages that
// may come next, it takes the one a depth-first walk of the transitions meets first.
func stageOrder(def *ir.Definition) []ir.Step {
	stages := map[string]ir.Stage{}
	for _, st := range def.Stages {
		stages[st.Name] = st
	}
	var met []string
	before := map[string]map[string]bool{}
	open := map[string]bool{}
	var walk func(string)
	walk = func(name string) {
		met, open[name] = append(met, name), true
		for _, t := range stages[name].Next {
			if t.To == ir.End || open[t.To] {
				continue
			}
			if before[t.To] == nil {
				before[t.To] = map[string]bool{}
				walk(t.To)
			}
			before[t.To][name] = true
		}
		open[name] = false
	}
	before[def.Start] = map[string]bool{}
	walk(def.Start)
	for _, st := range def.Stages {
		if before[st.Name] == nil {
			before[st.Name] = map[string]bool{}
			walk(st.Name)
		}
	}
	var out []ir.Step
	for len(met) > 0 {
		i := slices.IndexFunc(met, func(name string) bool { return len(before[name]) == 0 })
		name := met[i]
		met = slices.Delete(met, i, i+1)
		for _, b := range before {
			delete(b, name)
		}
		out = append(out, stages[name].Step)
	}
	return out
}

// row is the state of a top-level step.
func (r *runner) row(step string) *StepState {
	return &r.rows[slices.IndexFunc(r.rows, func(s StepState) bool { return s.Name == step })]
}

// begin marks a top-level step as running. A step that already ended in this round starts the
// next one, whatever the order of the checklist (TestANewRoundDropsOldReportsInAnyOrder).
func (r *runner) begin(ctx workflow.Context, step ir.Step) {
	row, now := r.row(step.Name), workflow.Now(ctx)
	next := StepState{Name: row.Name, Kind: row.Kind, Status: StatusRunning, Times: row.Times + 1, Since: &now, Unlisted: row.Unlisted}
	r.takeEvents(step, next.Visit())
	if i := slices.IndexFunc(r.ahead, func(s StepState) bool { return s.Name == step.Name }); i >= 0 {
		r.passOver(r.ahead[:i])
		r.ahead = r.ahead[i+1:]
	}
	if i := slices.Index(r.round, step.Name); i >= 0 {
		since := r.round[i+1:]
		var again []StepState
		if r.last != nil && row.Times > 0 && slices.Contains(since, r.last.From) {
			next.Back = r.last
		}
		r.keep(*row)
		for _, name := range since {
			later := r.row(name)
			r.keep(*later)
			again = append(again, *later)
			*later = StepState{Name: later.Name, Kind: later.Kind, Status: StatusPending, Times: later.Times, Unlisted: later.Unlisted}
		}
		r.round, r.ahead = r.round[:i], append(again, r.ahead...)
	}
	r.round = append(r.round, step.Name)
	switch step.Kind {
	case ir.KindApproval:
		next.Until = new(now.Add(minPositive(step.Approval.Policy.Deadline, step.Timeout)))
	case ir.KindWaitEvent:
		next.Until = new(now.Add(step.Timeout))
	}
	if info := workflow.GetInfo(ctx); !r.historyFull && r.in.Definition.MessagesTo != nil &&
		(info.GetCurrentHistoryLength() > maxReturnEvents || info.GetCurrentHistorySize() > maxReturnBytes) {
		r.historyFull = true
		workflow.GetLogger(ctx).Warn("the run's history has no room for messages to send the run back, so they wait until a stage that takes them starts",
			"run", r.id, "events", info.GetCurrentHistoryLength(), "bytes", info.GetCurrentHistorySize())
	}
	if next.MessagesTo = r.messagesTo(step.Name); slices.Contains(r.in.Definition.MessagesTo, step.Name) {
		r.receiver = step.Name
	}
	*row, r.now = next, row
	r.changed(false)
}

// keep adds s, which the new round replaces, to RunStatus.Earlier if there is something to say about it. The new
// round can begin before anyone has read s.
func (r *runner) keep(s StepState) {
	endedWell := s.Failed == 0 && (s.Status == StatusSucceeded || s.Status == StatusSkipped)
	if endedWell && s.Report == "" && s.Back == nil || slices.ContainsFunc(r.earlier, func(e StepState) bool { return e.Visit() == s.Visit() }) {
		return
	}
	r.earlier = latest(r.earlier, s, maxEarlier)
}

// passOver has the steps that the new round went past, or never came to, say again how they ended before. They
// count as this round's, so that they are to do again when the run goes back before them
// (TestARoundThatTakesAShorterWay).
func (r *runner) passOver(steps []StepState) {
	for _, s := range steps {
		if row := r.row(s.Name); row.Status == StatusPending {
			*row = s
			r.round = append(r.round, s.Name)
		}
	}
}

// end marks a top-level step with how it ended.
func (r *runner) end(ctx workflow.Context, step string, status StepStatus) {
	if !slices.Contains(r.round, step) {
		r.round = append(r.round, step)
	}
	row := r.row(step)
	row.Status, row.Until, row.Ended, row.Agents, row.MessagesTo = status, nil, new(workflow.Now(ctx)), 0, ""
	gaveUp := status == StatusTimedOut && row.Kind == ir.KindWaitEvent && row.Report == "" && row.Asks == ""
	r.changed(false)
	endedWell := status == StatusSucceeded && row.Failed == 0
	if status != StatusSkipped && !gaveUp && (!row.Unlisted || !endedWell) {
		r.last = &Return{From: step, Visit: row.Visit(), Status: status, Failed: row.Failed, Of: row.Of, Report: row.Report}
	}
}

// broke says whether a branch or an item failed, by its error or by a step that failed and let
// it go on.
func (sc *scope) broke(steps []ir.Step, err error) bool {
	return err != nil || slices.ContainsFunc(steps, func(s ir.Step) bool {
		sr := sc.steps[s.Name]
		return sr.Status == StatusFailed || sr.Status == StatusTimedOut && s.Kind == ir.KindWorkflow
	})
}

// bodyEnded counts a branch or an item of the fan-out that runs, unless its cancel ended it.
func (r *runner) bodyEnded(sc *scope, steps []ir.Step, err error) {
	r.changed(false)
	switch {
	case temporal.IsCanceledError(err):
	case sc.broke(steps, err):
		r.now.Failed++
	default:
		r.now.Done++
	}
}

// Current is the step that runs now, or nil. One runs at a time, because only the branches and
// items inside a step run at once.
func (s *RunStatus) Current() *StepState {
	i := slices.IndexFunc(s.Steps, func(st StepState) bool { return st.Status == StatusRunning })
	if i < 0 {
		return nil
	}
	return &s.Steps[i]
}

// Asked takes the agent that asked the open human task off the current step's Agents. An
// approval's task, whose ID ends in /h, has none.
func (s *RunStatus) Asked(task string) {
	if now := s.Current(); now != nil && now.Agents > 0 && !strings.HasSuffix(task, "/h") {
		now.Agents--
	}
}
