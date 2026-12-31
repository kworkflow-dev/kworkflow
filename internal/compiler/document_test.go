package compiler

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
)

func TestADocumentCompiles(t *testing.T) {
	wf := loop(t)
	wf.Spec.Stages["implement"] = withDocument(wf.Spec.Stages["implement"], "Change", "${{ steps.implement.output.data.?plan.orValue('') }}")
	wf.Spec.Stages["review"].Next[0].When = "steps.implement.document.version > 0 && steps.implement.document.text != ''"
	wf.Spec.Stages["implement"].Document.Text = "${{ steps.implement.document.version == 0 ? 'first' : 'later' }}"
	def, err := Compile(wf, 0)
	require.NoError(t, err)
	for _, st := range def.Stages {
		if st.Name != "implement" {
			require.Nil(t, st.Document, st.Name)
			continue
		}
		require.Equal(t, "Change", st.Document.Name)
		require.Equal(t, "${{ steps.implement.document.version == 0 ? 'first' : 'later' }}", st.Document.Text)
	}
	plain, err := Compile(loop(t), 0)
	require.NoError(t, err)
	require.NotEqual(t, plain.Digest, def.Digest)
}

// The CRD's pattern, which counts a space of U+3000 as no space, is the compiler's rule too.
func TestADocumentNameFollowsTheCRDPattern(t *testing.T) {
	wf := loop(t)
	wf.Spec.Stages["implement"] = withDocument(wf.Spec.Stages["implement"], "Plan\u3000", "x")
	_, err := Compile(wf, 0)
	require.NoError(t, err)
}

func TestADocumentOfAStep(t *testing.T) {
	wf := valid()
	wf.Spec.Steps[0].Document = &v1alpha1.Document{Name: "Analysis", Text: "${{ steps.analyze.output.text }}"}
	wf.Spec.Steps[1].Approval.Body = "${{ steps.analyze.document.text }}"
	def, err := Compile(wf, 0)
	require.NoError(t, err)
	require.Equal(t, "Analysis", def.Steps[0].Document.Name)
}

func withDocument(st v1alpha1.Stage, name, text string) v1alpha1.Stage {
	st.Document = &v1alpha1.Document{Name: name, Text: text}
	return st
}

func TestADocumentTheCompilerRefuses(t *testing.T) {
	long := func(n int) string { return strings.Repeat("x", n) }
	for name, tt := range map[string]struct {
		mutate func(*v1alpha1.Workflow)
		want   string
	}{
		"an empty name": {func(w *v1alpha1.Workflow) {
			w.Spec.Stages["implement"] = withDocument(w.Spec.Stages["implement"], "", "x")
		}, `stage "implement": document.name: "" must be one line of 1 to 40 characters`},
		"a name of 41 characters": {func(w *v1alpha1.Workflow) {
			w.Spec.Stages["implement"] = withDocument(w.Spec.Stages["implement"], long(41), "x")
		}, "must be one line of 1 to 40 characters"},
		"a name of two lines": {func(w *v1alpha1.Workflow) {
			w.Spec.Stages["implement"] = withDocument(w.Spec.Stages["implement"], "The\nplan", "x")
		}, "must be one line"},
		"a name with spaces around it": {func(w *v1alpha1.Workflow) {
			w.Spec.Stages["implement"] = withDocument(w.Spec.Stages["implement"], " Plan", "x")
		}, "without spaces around it"},
		"a text that reads its own document": {func(w *v1alpha1.Workflow) {
			w.Spec.Stages["implement"] = withDocument(w.Spec.Stages["implement"], "Plan", "${{ steps.implement.document.text }}")
		}, "steps.implement.document.text is not available here"},
		"a name that two documents have": {func(w *v1alpha1.Workflow) {
			w.Spec.Stages["implement"] = withDocument(w.Spec.Stages["implement"], "Plan", "x")
			w.Spec.Stages["review"] = withDocument(w.Spec.Stages["review"], "Plan", "x")
		}, `document.name: "Plan" is the name of the document of "implement" too`},
		"no text": {func(w *v1alpha1.Workflow) {
			w.Spec.Stages["implement"] = withDocument(w.Spec.Stages["implement"], "Plan", "")
		}, "document.text: set a template"},
		"a stage that is no agent": {func(w *v1alpha1.Workflow) {
			w.Spec.Stages["approve"] = withDocument(w.Spec.Stages["approve"], "Plan", "x")
		}, `stage "approve": document: only an agent stage has one`},
		"a text that reads no step": {func(w *v1alpha1.Workflow) {
			w.Spec.Stages["implement"] = withDocument(w.Spec.Stages["implement"], "Plan", "${{ steps.nope.output.text }}")
		}, "document.text: "},
		"a document read from a step without one": {func(w *v1alpha1.Workflow) {
			w.Spec.Stages["review"].Next[0].When = "steps.implement.document.version > 0"
		}, "steps.implement.document is not available here"},
		"a field that a document has not": {func(w *v1alpha1.Workflow) {
			w.Spec.Stages["implement"] = withDocument(w.Spec.Stages["implement"], "Plan", "x")
			w.Spec.Stages["review"].Next[0].When = "steps.implement.document.body != ''"
		}, "steps.implement.document has no field body (only text and version)"},
		"a document in a parallel": {func(w *v1alpha1.Workflow) {
			r := w.Spec.Stages["review"]
			r.Agent, r.Document = nil, &v1alpha1.Document{Name: "Plan", Text: "x"}
			r.Parallel = &v1alpha1.ParallelStep{Branches: []v1alpha1.Branch{
				{Steps: []v1alpha1.LeafStep{{Name: "security", Agent: w.Spec.Stages["implement"].Agent}}},
				{Steps: []v1alpha1.LeafStep{{Name: "style", Agent: w.Spec.Stages["implement"].Agent}}},
			}}
			w.Spec.Stages["review"] = r
		}, `stage "review": document: only an agent stage has one`},
		"a stage that takes messages and has no report": {func(w *v1alpha1.Workflow) {
			w.Spec.Stages["implement"] = withDocument(w.Spec.Stages["implement"], "Plan", "x")
			w.Spec.Conversation = &v1alpha1.Conversation{MessagesTo: []string{"implement"}}
		}, `stage "implement": a stage in conversation.messagesTo that has a document needs a report`},
	} {
		t.Run(name, func(t *testing.T) {
			wf := loop(t)
			wf.Spec.Stages["implement"].Agent.ContinueFrom = ""
			wf.Spec.Stages["implement"] = withReport(wf.Spec.Stages["implement"], "")
			tt.mutate(wf)
			_, err := Compile(wf, 0)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func withReport(st v1alpha1.Stage, report string) v1alpha1.Stage {
	st.Report = report
	return st
}

func TestAWorkflowMayHaveEightDocuments(t *testing.T) {
	build := func(n int) *v1alpha1.Workflow {
		wf := valid()
		wf.Spec.Steps = nil
		for i := range n {
			step := valid().Spec.Steps[0]
			step.Name = "s" + string(rune('a'+i))
			step.If = ""
			step.Document = &v1alpha1.Document{Name: "Doc " + string(rune('a'+i)), Text: "x"}
			wf.Spec.Steps = append(wf.Spec.Steps, step)
		}
		wf.Spec.Output = nil
		return wf
	}
	_, err := Compile(build(8), 0)
	require.NoError(t, err)
	_, err = Compile(build(9), 0)
	require.ErrorContains(t, err, "a Workflow may have 8 documents at most, and this one has 9")
}
