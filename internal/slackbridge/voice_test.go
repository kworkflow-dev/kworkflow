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
	// These files have the bridge's own thread code, which goes away. Only the texts in shared stay.
	old := []string{"answers.go", "checklist.go", "failures.go", "gap.go", "news.go", "replies.go", "report.go", "status.go", "talk.go", "updates.go"}
	shared := []string{"cutShort", "keepsOn", "askStop", "howToStop"}
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	files = slices.DeleteFunc(files, func(name string) bool { return strings.HasSuffix(name, "_test.go") })
	read := map[string]bool{}
	chattest.OneVoice(t, files, func(file string, n ast.Node) bool {
		if spec, ok := n.(*ast.ValueSpec); ok && slices.Contains(shared, spec.Names[0].Name) {
			read[spec.Names[0].Name] = true
			return true
		}
		return !slices.Contains(old, file)
	}, map[string]string{
		"agents: %q is neither a channel ID nor %s":             "an error in the bridge's settings",
		"agents: %s needs a namespace and a name":               "an error in the bridge's settings",
		"agents: %s has context %q, which is neither %s nor %s": "an error in the bridge's settings",
		"kworkflow.agent.namespace":                             "a span's attribute",
		"kworkflow.agent.name":                                  "a span's attribute",
		"A message sent this back to the agent.":                "the bridge's own thread code, which goes away",
		talkElsewhere:                                           "the bridge's own thread code, which goes away",
	})
	require.Len(t, read, len(shared), "%v", read)
}
