package slackbridge

import (
	"go/ast"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
)

// TestOneVoice reads the texts of the bridge that the threads of internal/chat/thread show too.
func TestOneVoice(t *testing.T) {
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	files = slices.DeleteFunc(files, func(name string) bool { return strings.HasSuffix(name, "_test.go") })
	chattest.OneVoice(t, files, func(string, ast.Node) bool { return true }, map[string]string{
		"agents: %q is neither a channel ID nor %s":             "an error in the bridge's settings",
		"agents: %s needs a namespace and a name":               "an error in the bridge's settings",
		"agents: %s has context %q, which is neither %s nor %s": "an error in the bridge's settings",
		"agent": "the title of a post that the old bridge made, which is read and never written",
		"\n\n_Mention me again in this thread to go on. The agent gets only the messages that mention me._": "text of an old post, which withoutHints cuts and nobody writes",
		"_The agent's session was gone, so it knows only what it could read in this thread._\n\n":           "text of an old post, which withoutHints cuts and nobody writes",
		"_The agent's session was gone, so it no longer knows what was said before._\n\n":                   "text of an old post, which withoutHints cuts and nobody writes",
	})
}
