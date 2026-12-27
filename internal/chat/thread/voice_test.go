package thread

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
)

// another is a word for somebody besides the one teammate who speaks in a thread.
var another = regexp.MustCompile(`(?i)\bagents?\b`)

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
		if another.MatchString(text) {
			t.Errorf("the thread says %q, and people know only one teammate there", text)
		}
	}
}

// TestOneVoice finds the texts that no test's screen has, in the source. inOneVoice checks each screen of the other
// tests.
func TestOneVoice(t *testing.T) {
	unseen := map[string]string{
		"message agent":            "the name of a span",
		"read an agent's turns":    "a line of the worker's log",
		"the agent may still work": "an error that only Temporal's UI shows",
		"Messages in runs' chat threads that a run's agent was asked to answer, by outcome.": "a metric's description",
		"Messages to the agent of a channel that a chat thread answered, by outcome.":        "a metric's description",
	}
	found := map[string]bool{}
	for _, dir := range []string{".", ".."} {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		require.NoError(t, err)
		for _, name := range files {
			if strings.HasSuffix(name, "_test.go") {
				continue
			}
			set := token.NewFileSet()
			file, err := parser.ParseFile(set, name, nil, parser.SkipObjectResolution)
			require.NoError(t, err)
			ast.Inspect(file, func(n ast.Node) bool {
				if field, ok := n.(*ast.Field); ok {
					field.Tag = nil
				}
				lit, ok := n.(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					return true
				}
				text, err := strconv.Unquote(lit.Value)
				require.NoError(t, err)
				if another.MatchString(text) && unseen[text] == "" {
					t.Errorf("%s: %q can reach a thread", set.Position(lit.Pos()), text)
				}
				found[text] = true
				return true
			})
		}
	}
	for text := range unseen {
		require.True(t, found[text], "%q is gone, so it needs no exception", text)
	}
}
