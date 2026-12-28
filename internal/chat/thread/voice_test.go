package thread

import (
	"go/ast"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
)

// inOneVoice fails when p names an agent in kworkflow's own words. What an author, a person or a model wrote is
// bold, code, a quote or Markdown.
func inOneVoice(t testing.TB, p chat.Post) {
	t.Helper()
	var said []string
	add := func(l line) {
		for _, piece := range l {
			if !piece.Bold && !piece.Code {
				said = append(said, piece.Text)
			}
		}
	}
	for _, part := range p.Parts {
		add(part.Line)
	}
	add(p.Note)
	for _, b := range p.Buttons {
		if b.Action != chat.Open && b.Action != chat.Answer {
			said = append(said, b.Label)
		}
		if b.Confirm != nil {
			said = append(said, b.Confirm.Title, b.Confirm.Text, b.Confirm.Yes, b.Confirm.No)
		}
	}
	for _, text := range said {
		if chattest.Another.MatchString(text) && text != agentNoReply {
			t.Errorf("the thread says %q, and people know only one teammate there", text)
		}
	}
}

// TestOneVoice finds the texts that no test's screen has, in the source. inOneVoice checks each screen of the other
// tests. Of internal/engine it reads the titles that agentstep.go gives to an agent's questions.
func TestOneVoice(t *testing.T) {
	const questions = "../../engine/agentstep.go"
	files := []string{questions}
	for _, dir := range []string{".", ".."} {
		all, err := filepath.Glob(filepath.Join(dir, "*.go"))
		require.NoError(t, err)
		files = append(files, slices.DeleteFunc(all, func(name string) bool { return strings.HasSuffix(name, "_test.go") })...)
	}
	titles := 0
	chattest.OneVoice(t, files, func(file string, n ast.Node) bool {
		if file != questions {
			return true
		}
		a, ok := n.(*ast.AssignStmt)
		ok = ok && slices.ContainsFunc(a.Lhs, func(e ast.Expr) bool {
			to, ok := e.(*ast.SelectorExpr)
			return ok && to.Sel.Name == "Title"
		})
		if ok {
			titles++
		}
		return ok
	}, map[string]string{
		"message agent":            "the name of a span",
		"read an agent's turns":    "a line of the worker's log",
		"the agent may still work": "an error that only Temporal's UI shows",
		"Messages in runs' chat threads that a run's agent was asked to answer, by outcome.": "a metric's description",
		"Messages to the agent of a channel that a chat thread answered, by outcome.":        "a metric's description",
		agentNoReply: "an operator has to know what the permission is for",
	})
	require.NotZero(t, titles, "the titles moved")
}
