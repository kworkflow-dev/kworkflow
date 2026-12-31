package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const (
	// maxDocumentText is how many bytes of a document's text a version keeps. A longer text ends with cutNote.
	maxDocumentText = 64 << 10
	// keptVersions is how many of a document's latest versions keep their text, and keptBytes is how much text the
	// versions of all documents of a run keep (TestADocumentKeepsItsLatestVersionsWithinTheLimits).
	keptVersions = 20
	keptBytes    = 1 << 20
	cutNote      = "\n\nThe text is cut here, because it is longer than 64 KiB."
)

// documentVersion is one text of a document. Text is empty once the run no longer keeps it.
type documentVersion struct {
	Number int
	At     time.Time
	// Hash covers the whole text, also what was cut, with its whitespace collapsed.
	Hash string
	Text string
}

// documentLog holds the versions of each document of a run, by the name of the step that makes it.
type documentLog map[string][]documentVersion

// latest is the newest version of the step's document, or a version 0 with no text.
func (l documentLog) latest(step string) documentVersion {
	if v := l[step]; len(v) > 0 {
		return v[len(v)-1]
	}
	return documentVersion{}
}

// add records text as the next version of step's document unless it has the words of the last one, and says whether
// it did. It then drops the texts that the run no longer keeps, oldest first, and never a document's latest.
func (l documentLog) add(step string, v documentVersion) bool {
	last := l.latest(step)
	if last.Hash == v.Hash {
		return false
	}
	v.Number = last.Number + 1
	l[step] = append(l[step], v)
	var old []*documentVersion
	size := 0
	for _, step := range slices.Sorted(maps.Keys(l)) {
		versions := l[step]
		for i := range versions {
			size += len(versions[i].Text)
			if i < len(versions)-1 {
				old = append(old, &versions[i])
			}
		}
		for i := 0; i < len(versions)-keptVersions; i++ {
			size -= len(versions[i].Text)
			versions[i].Text = ""
		}
	}
	slices.SortStableFunc(old, func(a, b *documentVersion) int { return a.At.Compare(b.At) })
	for _, v := range old {
		if size <= keptBytes {
			break
		}
		size -= len(v.Text)
		v.Text = ""
	}
	return true
}

// RunDocument is one document of a run. The run's status has only its latest version, and DocumentsQuery also has
// the texts that the run still keeps, oldest first.
type RunDocument struct {
	Step    string    `json:"step"`
	Name    string    `json:"name"`
	Version int       `json:"version"`
	At      time.Time `json:"at"`
	// Versions are only in DocumentsQuery's answer.
	Versions []DocumentText `json:"versions,omitempty"`
}

// DocumentText is the text of one version of a document.
type DocumentText struct {
	Version int       `json:"version"`
	At      time.Time `json:"at"`
	Text    string    `json:"text"`
}

// DocumentsQuery answers with the RunDocuments of a run, each with the texts it still keeps.
const DocumentsQuery = "kw-documents"

// documentList lists the run's documents that have a version, in the order of its steps.
func (r *runner) documentList(texts bool) []RunDocument {
	var out []RunDocument
	for _, step := range r.in.Definition.AllSteps() {
		versions := r.docs[step.Name]
		if step.Document == nil || len(versions) == 0 {
			continue
		}
		last := versions[len(versions)-1]
		d := RunDocument{Step: step.Name, Name: step.Document.Name, Version: last.Number, At: last.At}
		for _, v := range versions {
			if texts && v.Text != "" {
				d.Versions = append(d.Versions, DocumentText{Version: v.Number, At: v.At, Text: v.Text})
			}
		}
		out = append(out, d)
	}
	if texts {
		fitAnswer(out)
	}
	return out
}

// MaxDocumentsAnswer is how many bytes of JSON DocumentsQuery's answer holds at most. Temporal refuses a payload over
// 2 MiB, and the JSON of a text can be several times longer than the text, and encryption adds to it
// (TestTheDocumentsAnswerFitsTemporalsLimitForTextThatEscapesBadly).
const MaxDocumentsAnswer = 1 << 20

// fitAnswer drops the texts of the oldest versions of docs until the answer fits MaxDocumentsAnswer, and never the
// latest version of a document, so an answer can still be over when the latest versions alone are.
func fitAnswer(docs []RunDocument) {
	type ref struct {
		doc, version int
		at           time.Time
	}
	var old []ref
	size := 0
	for i, d := range docs {
		for j, v := range d.Versions {
			b, _ := json.Marshal(v)
			size += len(b) + 1
			if j < len(d.Versions)-1 {
				old = append(old, ref{i, j, v.At})
			}
		}
	}
	slices.SortStableFunc(old, func(a, b ref) int { return a.at.Compare(b.at) })
	drop := map[[2]int]bool{}
	for _, o := range old {
		if size <= MaxDocumentsAnswer {
			break
		}
		b, _ := json.Marshal(docs[o.doc].Versions[o.version])
		size -= len(b) + 1
		drop[[2]int{o.doc, o.version}] = true
	}
	for i := range docs {
		var kept []DocumentText
		for j, v := range docs[i].Versions {
			if !drop[[2]int{i, j}] {
				kept = append(kept, v)
			}
		}
		docs[i].Versions = kept
	}
}

// ReadDocuments reads the documents of the run with workflow ID id and the texts it keeps. A closed run whose worker
// can't replay it has none. It returns a *serviceerror.NotFound when no run has that ID.
func ReadDocuments(ctx context.Context, c RunClient, id string) ([]RunDocument, error) {
	d, err := c.DescribeWorkflow(ctx, id, "")
	if err != nil {
		return nil, err
	}
	if d.WorkflowType.Name != RunWorkflowName {
		return nil, serviceerror.NewNotFound("no run " + id)
	}
	var docs []RunDocument
	q, err := c.QueryWorkflow(ctx, id, d.WorkflowExecution.RunID, DocumentsQuery)
	if err == nil {
		err = q.Get(&docs)
	}
	if _, refused := errors.AsType[*serviceerror.QueryFailed](err); err != nil && (!refused || d.Status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING) {
		return nil, err
	}
	return docs, nil
}

// documentOf is the discussed stage's document and its latest version, which is number 0 before the first.
func (r *runner) documentOf(stage string) (ir.Document, documentVersion, bool) {
	for _, st := range r.in.Definition.Stages {
		if st.Name == stage && st.Document != nil {
			return *st.Document, r.docs.latest(stage), true
		}
	}
	return ir.Document{}, documentVersion{}, false
}

// document evaluates the text of a top-level agent step's document after a visit that succeeded, and records
// it as the next version when its words changed. An empty text, or one that fails, keeps the last version.
func (r *runner) document(ctx workflow.Context, step ir.Step) {
	if step.Document == nil {
		return
	}
	last := r.docs.latest(step.Name)
	out, ok := r.publicResult(ctx, "step "+step.Name+": document.text", publicInput{Template: step.Document.Text, Document: true, Last: last.Hash, Vars: r.vars(r.top)})
	if !ok || out.Text == "" {
		return
	}
	if r.docs == nil {
		r.docs = documentLog{}
	}
	if r.docs.add(step.Name, documentVersion{At: workflow.Now(ctx), Hash: out.Hash, Text: out.Text}) && !workflow.IsReplaying(ctx) {
		workflowSpan(ctx).AddEvent("a document got a new version", trace.WithAttributes(stepAttr.String(step.Name), attribute.Int("kworkflow.document.version", r.docs.latest(step.Name).Number)))
	}
}

// addDocuments gives each step with a document in steps the number of its latest version, which is 0 before the first,
// and its text, which is "" before the first, when a template reads the document in a way that may need it (the
// compiler decides: ir.Document.Read). Each activity's input holds these in the history.
func (r *runner) addDocuments(steps map[string]any) {
	for _, step := range r.in.Definition.AllSteps() {
		if m, ok := steps[step.Name].(map[string]any); ok && step.Document != nil {
			v := r.docs.latest(step.Name)
			doc := map[string]any{"version": v.Number}
			if step.Document.Read {
				doc["text"] = v.Text
			}
			m["document"] = doc
		}
	}
}

// documentBody is what an approval says of the document that it discusses: the text in place of a missing body, or
// the body and a line that names the version. With no version yet, a missing body says so.
func (r *runner) documentBody(body string) string {
	doc, v, ok := r.documentOf(r.receiver)
	switch {
	case !ok:
		return body
	case v.Number == 0 && body == "":
		return fmt.Sprintf("There's no %s yet.", doc.Name)
	case v.Number == 0:
		return body
	case body == "":
		return v.Text
	}
	return fmt.Sprintf("%s\n\n%s, version %d", body, doc.Name, v.Number)
}

// documentText is text as a document's version: cleaned, cut to maxDocumentText, with the hash of the whole.
func documentText(text string) (cut, hash string) {
	text = cleaned(text)
	sum := sha256.Sum256([]byte(strings.Join(strings.Fields(text), " ")))
	if len(text) > maxDocumentText {
		n := maxDocumentText
		for n > 0 && !utf8.RuneStart(text[n]) {
			n--
		}
		text = text[:n] + cutNote
	}
	return text, hex.EncodeToString(sum[:])
}
