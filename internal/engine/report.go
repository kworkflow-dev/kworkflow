package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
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

// public is a template that the Workflow's author shares with everyone who may read the run.
type public struct {
	Field    string
	Template string
	Address  bool `json:",omitempty"`
}

type publicInput struct {
	Templates []public
	Vars      map[string]any
}

// publicTexts has what each template gave, or "", and by field why one gave nothing. A reason can
// quote step data, and with encryption on, history hides an activity's result and not its error.
type publicTexts struct {
	Texts  []string
	Failed map[string]string `json:",omitempty"`
}

// evalPublic cleans each text here, so history holds no more than what people read.
func evalPublic(ctx context.Context, in publicInput) (publicTexts, error) {
	out := publicTexts{Texts: make([]string, len(in.Templates)), Failed: map[string]string{}}
	b := expr.NewBudget(ctx)
	for i, t := range in.Templates {
		v, err := b.Value(t.Template, in.Vars)
		if errors.Is(err, context.DeadlineExceeded) {
			return out, fmt.Errorf("%s: %w", t.Field, context.DeadlineExceeded)
		}
		text := expr.Format(v)
		if err == nil && t.Address {
			text, err = address(text)
		} else {
			text = oneLine(text, maxReport)
		}
		if err != nil {
			out.Failed[t.Field] = err.Error()
			continue
		}
		out.Texts[i] = text
	}
	return out, nil
}

var hostPort = regexp.MustCompile(`^[a-zA-Z0-9.-]+(:[0-9]+)?$`)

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
	if text = u.String(); len(text) > maxAddress {
		return "", fmt.Errorf("it is over %d characters", maxAddress)
	}
	return text, nil
}

// public evaluates templates. One that fails gives "" and doesn't fail the run
// (TestABadReportDoesNotFailTheRun).
func (r *runner) public(ctx workflow.Context, vars map[string]any, templates ...public) []string {
	out, err := evaluate(ctx, evalPublic, publicInput{Templates: templates, Vars: vars})
	if err != nil {
		workflow.GetLogger(ctx).Warn("a report or a part of the result is left out", "error", err)
		return make([]string, len(templates))
	}
	if len(out.Failed) > 0 {
		workflow.GetLogger(ctx).Warn("a report or a part of the result is left out, and the evalPublic activity's result says why",
			"fields", slices.Sorted(maps.Keys(out.Failed)))
	}
	return out.Texts
}

// report evaluates what a top-level step that ended says came out of it.
func (r *runner) report(ctx workflow.Context, step ir.Step) {
	if step.Report == "" || r.top.steps[step.Name].Status == StatusSkipped {
		return
	}
	i := slices.IndexFunc(r.rows, func(s StepState) bool { return s.Name == step.Name })
	r.rows[i].Report = r.public(ctx, r.vars(r.top), public{Field: "step " + step.Name + ": report", Template: step.Report})[0]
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
	templates := []public{{Field: "conversation.result.text", Template: want.Text}}
	for i, l := range want.Links {
		templates = append(templates, public{Field: fmt.Sprintf("conversation.result.links[%d].url", i), Template: l.URL, Address: true})
	}
	dctx, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	texts := r.public(dctx, vars, templates...)
	r.result = &ir.Result{Text: texts[0], Quote: want.Quote}
	for i, l := range want.Links {
		if texts[i+1] != "" {
			r.result.Links = append(r.result.Links, ir.Link{Text: l.Text, URL: texts[i+1]})
		}
	}
}

// WithoutQuotes is s without the texts that can quote a run's input or output. Its readers get
// the texts only where a person chose who reads them.
func (s RunStatus) WithoutQuotes() RunStatus {
	s.Title, s.Result, s.Steps = "", nil, slices.Clone(s.Steps)
	for i := range s.Steps {
		row := &s.Steps[i]
		row.Report = ""
		if row.Back != nil {
			row.Back = &Return{From: row.Back.From, Status: row.Back.Status}
		}
	}
	return s
}
