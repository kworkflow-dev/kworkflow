package authoring_test

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jayaras/kagent-workflows/internal/authoring"
)

const jiraTool = `apiVersion: api.kagent.dev/v1alpha3
kind: RemoteMCPServer
metadata:
  name: jira
  labels:
    kworkflow.dev/authored-by: someone-else
spec:
  description: Jira, read-only
  url: https://mcp.example.com/jira
`

var toolHosts = []string{"mcp.example.com"}

func TestParseToolStampsTheAgentAndNamespace(t *testing.T) {
	tool, err := authoring.ParseTool(jiraTool, "assistant", testNS, toolHosts)
	require.NoError(t, err)
	require.Equal(t, "jira", tool.Name)
	require.Equal(t, testNS, tool.Namespace)
	require.Equal(t, map[string]string{authoring.AuthoredBy: "assistant"}, tool.Labels, "the YAML said someone-else")
	require.Equal(t, "https://mcp.example.com/jira", tool.Spec.URL)
}

func TestParseToolRefuses(t *testing.T) {
	for name, c := range map[string]struct{ old, new, want string }{
		"a header from a Secret":       {"  url:", "  headersFrom: [{name: Authorization, valueFrom: {type: Secret, name: github-mcp, key: authorization}}]\n  url:", "unknown field"},
		"a literal header":             {"  url:", "  headersFrom: [{name: Host, value: evil.example.com}]\n  url:", "unknown field"},
		"userinfo":                     {"https://", "https://u:p@", "without userinfo"},
		"an upper-case scheme":         {"https://", "HTTPS://", "only http or https"},
		"a passed-through token":       {"  url:", "  tokenPassthrough: true\n  url:", "unknown field"},
		"an actor JWT":                 {"  url:", "  actorJwt: {audiences: [x]}\n  url:", "unknown field"},
		"sharing":                      {"  url:", "  allowedNamespaces: {from: All}\n  url:", "unknown field"},
		"tls":                          {"  url:", "  tls: {disableVerify: true}\n  url:", "unknown field"},
		"another host":                 {"mcp.example.com", "evil.example.com", "without userinfo: mcp.example.com"},
		"another host after userinfo":  {"mcp.example.com", "mcp.example.com@evil.example.com", "only http or https"},
		"another scheme":               {"https://", "file://", "only http or https"},
		"a relative URL":               {"https://mcp.example.com/jira", "mcp.example.com/jira", "only http or https"},
		"another kind":                 {"kind: RemoteMCPServer", "kind: MCPServer", "is not api.kagent.dev/v1alpha3 RemoteMCPServer"},
		"another namespace":            {"  name: jira", "  name: jira\n  namespace: kube-system", `namespace "kube-system"`},
		"a name outside the directory": {"name: jira", "name: ../jira", `name "../jira"`},
		"a second document":            {"/jira\n", "/jira\n---\n" + jiraTool, "one RemoteMCPServer per call"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := authoring.ParseTool(strings.Replace(jiraTool, c.old, c.new, 1), "assistant", testNS, toolHosts)
			require.ErrorContains(t, err, c.want)
		})
	}
}

// The skill's RemoteMCPServer example is one the server accepts. Its fence is "yaml tool",
// which the skill's own test, for kworkflow.dev kinds only, skips.
func TestSkillToolExample(t *testing.T) {
	src, err := os.ReadFile("../../skills/kagent-workflows/SKILL.md")
	require.NoError(t, err)
	blocks := regexp.MustCompile("(?ms)^```yaml tool\n(.*?)^```").FindAllSubmatch(src, -1)
	require.Len(t, blocks, 1)
	_, err = authoring.ParseTool(string(blocks[0][1]), "assistant", testNS, toolHosts)
	require.NoError(t, err)
}
