package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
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
// and its text, which is "" before the first, when a template of the Workflow reads a document's text. Each
// activity's input holds these in the history.
func (r *runner) addDocuments(steps map[string]any) {
	for _, step := range r.in.Definition.AllSteps() {
		if m, ok := steps[step.Name].(map[string]any); ok && step.Document != nil {
			v := r.docs.latest(step.Name)
			doc := map[string]any{"version": v.Number}
			if r.readsDocuments() {
				doc["text"] = v.Text
			}
			m["document"] = doc
		}
	}
}

// readsDocuments says whether any template of the Workflow reads steps.<name>.document, for a step that has a
// document. It over-counts a read of the number, and never misses a read of the text, because the compiler lets an
// expression read a step only as steps.<name> (TestADocumentsTextIsInTheHistoryOnlyWhenARunReadsIt).
func (r *runner) readsDocuments() bool {
	if r.docRead == 0 {
		r.docRead = -1
		if raw, err := json.Marshal(r.in.Definition); err != nil || documentRead.Match(raw) {
			r.docRead = 1
		}
	}
	return r.docRead == 1
}

var documentRead = regexp.MustCompile(`steps\s*\.\s*[^.\s]+\s*\.\s*\??\s*document`)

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
