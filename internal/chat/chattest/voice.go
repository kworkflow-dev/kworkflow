package chattest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"regexp"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

// Another finds a word for somebody besides the one teammate who speaks in a thread, or what follows an agent's name.
var Another = regexp.MustCompile(`(?i)\bagents?\b|\bpass(es|ed|ing)?\b.*\bon\b|^ (asks|wants)\b`)

// OneVoice fails for each text in the Go files that Another finds and that except, which gives a reason for each,
// lacks. It also fails for an exception that no file has. It reads only the declarations that people picks.
func OneVoice(t *testing.T, files []string, people func(file string, n ast.Node) bool, except map[string]string) {
	t.Helper()
	found := map[string]bool{}
	for _, name := range files {
		set := token.NewFileSet()
		file, err := parser.ParseFile(set, name, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		text := func(n ast.Node) bool {
			if field, ok := n.(*ast.Field); ok {
				field.Tag = nil
			}
			lit, ok := n.(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return true
			}
			said, err := strconv.Unquote(lit.Value)
			require.NoError(t, err)
			if Another.MatchString(said) && except[said] == "" {
				t.Errorf("%s: %q can reach a thread", set.Position(lit.Pos()), said)
			}
			found[said] = true
			return true
		}
		ast.Inspect(file, func(n ast.Node) bool {
			if n == nil || !people(name, n) {
				return true
			}
			ast.Inspect(n, text)
			return false
		})
	}
	for said := range except {
		require.True(t, found[said], "%q is gone, so it needs no exception", said)
	}
}
