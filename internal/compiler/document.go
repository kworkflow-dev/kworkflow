package compiler

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"unicode/utf8"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// maxDocumentName is the longest name of a document, and documentName its shape, as the CRD says.
const maxDocumentName = 40

var documentName = regexp.MustCompile(`^\S([^\r\n]*\S)?$`)

// withDocuments are the names of the steps and stages that have a document.
func withDocuments(steps []v1alpha1.Step) map[string]bool {
	out := map[string]bool{}
	for _, s := range steps {
		if s.Document != nil {
			out[s.Name] = true
		}
	}
	return out
}

// checkDocuments refuses the documents that the CRD can't judge alone: how many there are, that their names differ,
// and that an agent stage which takes messages has a report to answer with. The CRD checks one name's shape too, and
// a Workflow that never reaches the API server doesn't get that check.
func checkDocuments(spec *v1alpha1.WorkflowSpec) error {
	var errs []error
	names := map[string]string{}
	for _, s := range spec.AllSteps() {
		d := s.Document
		if d == nil {
			continue
		}
		kind := "step"
		if _, ok := spec.Stages[s.Name]; ok {
			kind = "stage"
		}
		where := fmt.Sprintf("%s %q: document", kind, s.Name)
		switch {
		case s.Agent == nil:
			errs = append(errs, fmt.Errorf("%s: only an agent %s has one", where, kind))
		case utf8.RuneCountInString(d.Name) > maxDocumentName || !documentName.MatchString(d.Name):
			errs = append(errs, fmt.Errorf("%s.name: %q must be one line of 1 to %d characters, without spaces around it", where, d.Name, maxDocumentName))
		case names[d.Name] != "":
			errs = append(errs, fmt.Errorf("%s.name: %q is the name of the document of %q too; document names are unique in the Workflow", where, d.Name, names[d.Name]))
		}
		if d.Name != "" {
			names[d.Name] = s.Name
		}
		if d.Text == "" {
			errs = append(errs, fmt.Errorf("%s.text: set a template", where))
		}
		if c := spec.Conversation; c != nil && slices.Contains(c.MessagesTo, s.Name) && s.Report == "" {
			errs = append(errs, fmt.Errorf("stage %q: a stage in conversation.messagesTo that has a document needs a report, because that is how people read what the agent answers", s.Name))
		}
	}
	if len(names) > ir.MaxDocuments {
		errs = append(errs, fmt.Errorf("a Workflow may have %d documents at most, and this one has %d", ir.MaxDocuments, len(names)))
	}
	return errors.Join(errs...)
}

// lowerDocument is d as the IR has it, or nil.
func lowerDocument(d *v1alpha1.Document) *ir.Document {
	if d == nil {
		return nil
	}
	return &ir.Document{Name: d.Name, Text: d.Text}
}

// documentText checks the document text of a step, which may read the steps in seen, its own document as it was
// before the visit included.
func (l *lowerer) documentText(d *v1alpha1.Document, seen map[string]bool) error {
	if d == nil {
		return nil
	}
	return checkTemplate("document.text", d.Text, l.hide(expr.StepScope(seen)))
}

// markDocumentReads says in each document whether a template reads it beyond the status, the output and the visits of
// its step. A read that the compiler can't tell from one that needs the text counts as one.
func (l *lowerer) markDocumentReads(def *ir.Definition) {
	for i := range def.Steps {
		if d := def.Steps[i].Document; d != nil {
			d.Read = l.documentReads[def.Steps[i].Name]
		}
	}
	for i := range def.Stages {
		if d := def.Stages[i].Document; d != nil {
			d.Read = l.documentReads[def.Stages[i].Name]
		}
	}
}
