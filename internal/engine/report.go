package engine

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const (
	// maxReport is how many characters a step's report, or a result's text, may have.
	maxReport = 500
	// maxAddress is the longest address of a result's link.
	maxAddress = 1000
)

// publicInput is a template that the Workflow's author shares with everyone who may read the run.
type publicInput struct {
	Template string
	Address  bool
	Vars     map[string]any
}

// publicText is what a template gave, or why it gave nothing. The reason can quote step data, and
// with encryption on, history hides an activity's result and not its error.
type publicText struct {
	Text   string `json:",omitempty"`
	Failed string `json:",omitempty"`
}

// evalPublic cleans the text here, so history holds no more than what people read.
func evalPublic(ctx context.Context, in publicInput) (publicText, error) {
	v, err := expr.NewBudget(ctx).Value(in.Template, in.Vars)
	if errors.Is(err, context.DeadlineExceeded) {
		return publicText{}, context.DeadlineExceeded
	}
	text := expr.Format(v)
	if err == nil && in.Address {
		text, err = address(text)
	} else {
		text = oneLine(text, maxReport)
	}
	if err != nil {
		return publicText{Failed: err.Error()}, nil
	}
	return publicText{Text: text}, nil
}

var (
	hostPort = regexp.MustCompile(`^[a-zA-Z0-9.-]+(:[0-9]+)?$`)
	// urlText has the characters of RFC 3986 but for *, which Slack can read as bold.
	urlText = regexp.MustCompile(`^[a-zA-Z0-9._~:/?#\[\]@!$&'()+,;=%-]+$`)
)

// address is text as a web address, or an error for one that a reader could take for another
// (TestALinksAddress).
func address(text string) (string, error) {
	if text = oneLine(text, maxAddress+1); text == "" {
		return "", nil
	}
	u, err := url.Parse(text)
	switch {
	case err != nil:
		return "", errors.New("it is not an address")
	case u.Scheme != "http" && u.Scheme != "https":
		return "", errors.New("it is no http or https address")
	case u.User != nil || !hostPort.MatchString(u.Host):
		return "", errors.New("its host is not a plain name")
	}
	switch text = u.String(); {
	case len(text) > maxAddress:
		return "", fmt.Errorf("it is over %d characters", maxAddress)
	case !urlText.MatchString(text):
		return "", errors.New("it has a character that an address must escape")
	}
	return text, nil
}

// public evaluates the template of field. One that fails gives "" and doesn't fail the run
// (TestABadReportDoesNotFailTheRun).
func (r *runner) public(ctx workflow.Context, field string, in publicInput) string {
	out, err := evaluate(ctx, evalPublic, in)
	switch {
	case err != nil:
		workflow.GetLogger(ctx).Warn("a report or a part of the result is left out", "field", field, "error", err)
	case out.Failed != "":
		workflow.GetLogger(ctx).Warn("a report or a part of the result is left out, and the evalPublic activity's result says why", "field", field)
	}
	return out.Text
}

// report evaluates what a top-level step that ended says came out of it.
func (r *runner) report(ctx workflow.Context, step ir.Step) {
	if step.Report == "" || r.top.steps[step.Name].Status == StatusSkipped {
		return
	}
	r.row(step.Name).Report = r.public(ctx, "step "+step.Name+": report", publicInput{Template: step.Report, Vars: r.vars(r.top)})
}

// conclude evaluates the definition's Result, also for a run that failed or was cancelled
// (TestEveryEndHasItsResult). Steps that never ran read as pending.
func (r *runner) conclude(ctx workflow.Context) {
	want := r.in.Definition.Result
	if want == nil {
		return
	}
	vars := r.vars(r.top)
	steps := vars["steps"].(map[string]any)
	list := r.in.Definition.Steps
	for _, s := range slices.AppendSeq(slices.Clone(list), ir.Leaves(list)) {
		if _, ok := steps[s.Name]; !ok {
			steps[s.Name] = map[string]any{"status": string(StatusPending), "output": emptyOutput(s)}
		}
	}
	dctx, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	result := &ir.Result{Text: r.public(dctx, "conversation.result.text", publicInput{Template: want.Text, Vars: vars}), Quote: want.Quote}
	for i, l := range want.Links {
		if to := r.public(dctx, fmt.Sprintf("conversation.result.links[%d].url", i), publicInput{Template: l.URL, Address: true, Vars: vars}); to != "" {
			result.Links = append(result.Links, ir.Link{Text: l.Text, URL: to})
		}
	}
	r.result = result
}

// WithoutQuotes is s without the texts that can quote a run's input or output.
func (s RunStatus) WithoutQuotes() RunStatus {
	s.Title, s.Result, s.Steps = "", nil, slices.Clone(s.Steps)
	for i := range s.Steps {
		s.Steps[i] = s.Steps[i].withoutReports()
	}
	return s
}

func (s StepState) withoutReports() StepState {
	s.Report = ""
	if s.Back != nil {
		back := *s.Back
		back.Report = ""
		s.Back = &back
	}
	return s
}
