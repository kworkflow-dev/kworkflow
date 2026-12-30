package authoring_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-github/v93/github"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/fakegithub"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const (
	watchFile   = "clusters/production/workflows/jira-dashboard-watch.yaml"
	watchBranch = "kagent-workflows/assistant/jira-dashboard-watch"
)

func tools(t *testing.T, srv *authoring.Server) []string {
	t.Helper()
	web := httptest.NewServer(srv.Handler(authoring.Tokens{"assistant-token": "assistant"}.Verify))
	t.Cleanup(web.Close)
	res, err := connect(t, web.URL, "assistant-token").ListTools(t.Context(), nil)
	require.NoError(t, err)
	var names []string
	for _, tool := range res.Tools {
		names = append(names, tool.Name)
	}
	slices.Sort(names)
	return names
}

func TestEachModeOffersOnlyItsLandingTool(t *testing.T) {
	direct := authoring.NewDirect(nil, nil, testNS, ir.Policy{}, nil, nil, 0, slog.Default())
	require.Equal(t, []string{"applyTool", "applyWorkflow", "compileWorkflow", "deleteTool", "deleteWorkflow", "listMine", "listRuns", "runStatus", "sendToRun", "startRun"}, tools(t, direct))
	gitops, err := authoring.NewGitOps(authoring.GitHub{API: "https://api.github.com/"}, nil, testNS, nil, 0, slog.Default())
	require.NoError(t, err)
	require.Equal(t, []string{"compileWorkflow", "deleteTool", "deleteWorkflow", "listMine", "listRuns", "proposeTool", "proposeWorkflow", "runStatus"}, tools(t, gitops))
}

// readWatch decodes the file GitOps mode wrote.
func readWatch(t *testing.T, content string) (v1alpha1.Workflow, v1alpha1.WorkflowTrigger) {
	t.Helper()
	docs := strings.Split(content, "---\n")
	require.Len(t, docs, 2)
	var wf v1alpha1.Workflow
	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, yaml.UnmarshalStrict([]byte(docs[0]), &wf))
	require.NoError(t, yaml.UnmarshalStrict([]byte(docs[1]), &trig))
	return wf, trig
}

// The authoring server in GitOps mode against an in-memory GitHub, driven through the MCP
// SDK's client.
func TestGitOpsMode(t *testing.T) {
	repo := fakegithub.New("example", "gitops", "main", "token-1")
	gh := httptest.NewServer(repo)
	t.Cleanup(gh.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("token-1\n"), 0o600))
	srv, err := authoring.NewGitOps(authoring.GitHub{API: gh.URL, TokenFile: tokenFile, Owner: "example", Repo: "gitops", Branch: "main", Dir: "clusters/production/workflows"}, noRuns{}, testNS, toolHosts, 0, slog.Default())
	require.NoError(t, err)
	tokens := authoring.Tokens{"assistant-token": "assistant", "intruder-token": "intruder"}
	web := httptest.NewServer(srv.Handler(tokens.Verify))
	t.Cleanup(web.Close)
	assistant := connect(t, web.URL, "assistant-token")
	intruder := connect(t, web.URL, "intruder-token")
	propose := func(cs *mcp.ClientSession, yaml string) (authoring.Receipt, string) {
		return call(t, cs, "proposeWorkflow", map[string]any{"yaml": yaml})
	}

	t.Run("a rejected compile opens no pull request", func(t *testing.T) {
		_, msg := propose(assistant, strings.Replace(watch, "*/10 * * * *", "every ten minutes", 1))
		require.Contains(t, msg, "cron")
		require.Empty(t, repo.Pulls())
		require.Equal(t, []string{"main"}, repo.Branches())
	})
	t.Run("a name that is not a watch's file in the directory opens no pull request and writes nothing", func(t *testing.T) {
		for _, name := range []string{"../../../../.github/workflows/pwn", "kustomization", "Bad_Name", "sub/x"} {
			_, msg := propose(assistant, strings.ReplaceAll(watch, "jira-dashboard-watch", name))
			require.Contains(t, msg, fmt.Sprintf("name %q", name))
			require.Empty(t, repo.Pulls(), name)
			require.Equal(t, []string{"main"}, repo.Branches(), name)
			require.Empty(t, repo.Files("main"), name)
		}
	})
	t.Run("compile reports the digest and writes nothing", func(t *testing.T) {
		r, _ := call(t, assistant, "compileWorkflow", map[string]any{"yaml": watch})
		require.True(t, strings.HasPrefix(r.Digest, "sha256:"))
		require.Equal(t, []string{"main"}, repo.Branches())
	})
	t.Run("propose writes the watch on a branch under the agent's label and opens a pull request", func(t *testing.T) {
		r, msg := propose(assistant, watch)
		require.Empty(t, msg)
		require.Equal(t, authoring.StateProposed, r.State)
		require.Equal(t, "https://github.com/example/gitops/pull/1", r.PullRequest)
		require.Equal(t, []fakegithub.Pull{{Number: 1, Title: "Add watch jira-dashboard-watch for agent assistant", Head: watchBranch, Base: "main", Open: true,
			Body: "The agent `assistant` proposed this through the kworkflow authoring server. Merging it lands the change; closing it drops the proposal."}}, repo.Pulls())
		_, onMain := repo.File("main", watchFile)
		require.False(t, onMain, "nothing lands before the merge")
		content, ok := repo.File(watchBranch, watchFile)
		require.True(t, ok)
		wf, trig := readWatch(t, content)
		require.Equal(t, "assistant", wf.Labels[authoring.AuthoredBy], "the YAML said someone-else")
		require.Equal(t, "assistant", trig.Labels[authoring.AuthoredBy])
		require.Equal(t, testNS, wf.Namespace)
		require.Equal(t, "Workflow", wf.Kind)
		require.False(t, trig.Spec.Suspend, "the merge is the gate, so a merged trigger runs")
		mine := list(t, assistant)
		require.Equal(t, []authoring.Receipt{{Name: "jira-dashboard-watch", State: authoring.StateProposed, PullRequest: r.PullRequest, Detail: "Add watch jira-dashboard-watch for agent assistant"}}, mine.Items)
	})
	t.Run("proposing again updates the same pull request", func(t *testing.T) {
		r, _ := propose(assistant, strings.Replace(watch, "*/10", "*/5", 1))
		require.Equal(t, "https://github.com/example/gitops/pull/1", r.PullRequest)
		require.Len(t, repo.Pulls(), 1)
		content, _ := repo.File(watchBranch, watchFile)
		require.Contains(t, content, "*/5 * * * *")
	})
	t.Run("a merged watch lists as merged, and proposing it unchanged opens nothing", func(t *testing.T) {
		require.NoError(t, repo.Merge(1))
		mine := list(t, assistant)
		require.Len(t, mine.Items, 1)
		require.Equal(t, authoring.StateMerged, mine.Items[0].State)
		require.True(t, strings.HasPrefix(mine.Items[0].Digest, "sha256:"))
		r, _ := propose(assistant, strings.Replace(watch, "*/10", "*/5", 1))
		require.Equal(t, authoring.Receipt{Name: "jira-dashboard-watch", Digest: mine.Items[0].Digest, State: authoring.StateMerged, Detail: "unchanged"}, r)
		require.Len(t, repo.Pulls(), 1)
	})
	t.Run("listRuns reads only a merged watch the agent authored", func(t *testing.T) {
		got, _, msg := listRuns(t, assistant, map[string]any{"name": "jira-dashboard-watch"})
		require.Empty(t, msg)
		require.Equal(t, authoring.Runs{Runs: []authoring.Run{}}, got)
		_, _, msg = listRuns(t, intruder, map[string]any{"name": "jira-dashboard-watch"})
		require.Equal(t, `nothing named "jira-dashboard-watch" is merged as yours`, msg)
		_, _, msg = listRuns(t, intruder, map[string]any{"name": "never-proposed"})
		require.Equal(t, `nothing named "never-proposed" is merged as yours`, msg, "a missing name and another agent's get one refusal")
	})
	t.Run("proposing the merged file while a change is open closes that pull request", func(t *testing.T) {
		r, _ := propose(assistant, watch)
		require.Equal(t, "https://github.com/example/gitops/pull/2", r.PullRequest)
		r, _ = propose(assistant, strings.Replace(watch, "*/10", "*/5", 1))
		require.Equal(t, authoring.StateMerged, r.State)
		require.Equal(t, "https://github.com/example/gitops/pull/2", r.PullRequest)
		require.False(t, repo.Pulls()[1].Open, "merging it would undo what the agent just asked for")
		require.NotContains(t, repo.Branches(), watchBranch)
	})
	t.Run("another agent can neither take over nor delete it", func(t *testing.T) {
		_, msg := propose(intruder, watch)
		require.Contains(t, msg, "was not authored by you")
		_, msg = call(t, intruder, "deleteWorkflow", map[string]any{"name": "jira-dashboard-watch"})
		require.Equal(t, `nothing named "jira-dashboard-watch" is yours`, msg)
		require.Empty(t, list(t, intruder).Items)
		require.Len(t, repo.Pulls(), 2)
	})
	t.Run("a name that is not an object name never reaches the repository", func(t *testing.T) {
		_, msg := call(t, assistant, "deleteWorkflow", map[string]any{"name": "../../../README"})
		require.Contains(t, msg, `name "../../../README"`)
	})
	t.Run("delete opens a pull request that removes the file", func(t *testing.T) {
		r, _ := call(t, assistant, "deleteWorkflow", map[string]any{"name": "jira-dashboard-watch"})
		require.Equal(t, authoring.StateProposed, r.State)
		require.Equal(t, "https://github.com/example/gitops/pull/3", r.PullRequest)
		require.Equal(t, "Delete watch jira-dashboard-watch for agent assistant", repo.Pulls()[2].Title)
		_, onBranch := repo.File(watchBranch, watchFile)
		require.False(t, onBranch)
		require.Equal(t, authoring.StateProposed, list(t, assistant).Items[0].State)
		require.NoError(t, repo.Merge(3))
		_, onMain := repo.File("main", watchFile)
		require.False(t, onMain)
		require.Empty(t, list(t, assistant).Items)
	})
	t.Run("deleting a watch that was never merged closes its pull request and deletes its branch", func(t *testing.T) {
		r, _ := propose(assistant, watch)
		require.Equal(t, "https://github.com/example/gitops/pull/4", r.PullRequest)
		r, _ = call(t, assistant, "deleteWorkflow", map[string]any{"name": "jira-dashboard-watch"})
		require.Equal(t, authoring.StateDeleted, r.State)
		require.False(t, repo.Pulls()[3].Open)
		require.NotContains(t, repo.Branches(), watchBranch, "withdrawing a proposal deletes its branch")
		require.Empty(t, list(t, assistant).Items)
		_, msg := call(t, assistant, "deleteWorkflow", map[string]any{"name": "jira-dashboard-watch"})
		require.Equal(t, `nothing named "jira-dashboard-watch" is yours`, msg)
	})
	t.Run("a rotated token takes effect without a restart", func(t *testing.T) {
		repo.SetToken("token-2")
		res, err := assistant.CallTool(t.Context(), &mcp.CallToolParams{Name: "listMine", Arguments: map[string]any{}})
		require.NoError(t, err)
		require.True(t, res.IsError, "GitHub refuses the old token")
		require.NoError(t, os.WriteFile(tokenFile, []byte("token-2\n"), 0o600))
		require.Empty(t, list(t, assistant).Items)
	})
}

// Tools in GitOps mode: the same pull request flow as watches, under their own directory and
// branches, so a tool and a watch may share a name.
func TestGitOpsModeTools(t *testing.T) {
	const toolFile, toolBranch = "workflows/tools/jira.yaml", "kagent-workflows-tools/assistant/jira"
	repo := fakegithub.New("example", "gitops", "main", "token")
	gh := httptest.NewServer(repo)
	t.Cleanup(gh.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("token"), 0o600))
	srv, err := authoring.NewGitOps(authoring.GitHub{API: gh.URL, TokenFile: tokenFile, Owner: "example", Repo: "gitops", Branch: "main", Dir: "workflows"}, nil, testNS, toolHosts, 0, slog.Default())
	require.NoError(t, err)
	web := httptest.NewServer(srv.Handler(authoring.Tokens{"assistant-token": "assistant", "intruder-token": "intruder"}.Verify))
	t.Cleanup(web.Close)
	assistant := connect(t, web.URL, "assistant-token")
	intruder := connect(t, web.URL, "intruder-token")

	t.Run("a tool the policy refuses opens no pull request", func(t *testing.T) {
		for _, bad := range []string{strings.Replace(jiraTool, "mcp.example.com", "evil.example.com", 1), strings.Replace(jiraTool, "https://", "https://u:p@", 1)} {
			_, msg := call(t, assistant, "proposeTool", map[string]any{"yaml": bad})
			require.NotEmpty(t, msg)
			require.Empty(t, repo.Pulls())
			require.Equal(t, []string{"main"}, repo.Branches())
		}
	})
	t.Run("propose writes the tool under the agent's label on its own branch and opens a pull request", func(t *testing.T) {
		r, msg := call(t, assistant, "proposeTool", map[string]any{"yaml": jiraTool})
		require.Empty(t, msg)
		require.Equal(t, authoring.Receipt{Name: "jira", State: authoring.StateProposed, PullRequest: "https://github.com/example/gitops/pull/1", Detail: "it lands once a person merges the pull request"}, r)
		require.Equal(t, "Add tool jira for agent assistant", repo.Pulls()[0].Title)
		require.Equal(t, toolBranch, repo.Pulls()[0].Head)
		content, ok := repo.File(toolBranch, toolFile)
		require.True(t, ok)
		var tool authoring.Tool
		require.NoError(t, yaml.UnmarshalStrict([]byte(content), &tool))
		require.Equal(t, "RemoteMCPServer", tool.Kind)
		require.Equal(t, testNS, tool.Namespace)
		require.Equal(t, map[string]string{authoring.AuthoredBy: "assistant"}, tool.Labels)
		require.NotContains(t, content, "creationTimestamp")
		mine := list(t, assistant)
		require.Empty(t, mine.Items)
		require.Equal(t, []authoring.Receipt{{Name: "jira", State: authoring.StateProposed, PullRequest: r.PullRequest, Detail: "Add tool jira for agent assistant"}}, mine.Tools)
	})
	t.Run("a watch of the same name is a different file", func(t *testing.T) {
		r, _ := call(t, assistant, "proposeWorkflow", map[string]any{"yaml": strings.ReplaceAll(watch, "jira-dashboard-watch", "jira")})
		require.Equal(t, authoring.StateProposed, r.State)
		require.Len(t, repo.Pulls(), 2)
		mine := list(t, assistant)
		require.Len(t, mine.Items, 1)
		require.Len(t, mine.Tools, 1)
	})
	t.Run("a merged tool lists as merged, and another agent can neither take it over nor delete it", func(t *testing.T) {
		require.NoError(t, repo.Merge(1))
		require.Equal(t, authoring.StateMerged, list(t, assistant).Tools[0].State)
		_, msg := call(t, intruder, "proposeTool", map[string]any{"yaml": jiraTool})
		require.Contains(t, msg, "was not authored by you")
		_, msg = call(t, intruder, "deleteTool", map[string]any{"name": "jira"})
		require.Equal(t, `nothing named "jira" is yours`, msg)
		require.Empty(t, list(t, intruder).Tools)
	})
	t.Run("deleteTool opens a pull request that removes the file", func(t *testing.T) {
		r, _ := call(t, assistant, "deleteTool", map[string]any{"name": "jira"})
		require.Equal(t, authoring.StateProposed, r.State)
		require.Equal(t, "Delete tool jira for agent assistant", repo.Pulls()[2].Title)
		require.NoError(t, repo.Merge(3))
		_, onMain := repo.File("main", toolFile)
		require.False(t, onMain)
		require.Empty(t, list(t, assistant).Tools)
		_, msg := call(t, assistant, "deleteTool", map[string]any{"name": "jira"})
		require.Equal(t, `nothing named "jira" is yours`, msg, "a missing name and another agent's get one refusal")
	})
}

// gitOpsServer serves GitOps mode over repo to the agents assistant and intruder. It passes
// each GitHub request, with its number since the last reset of the counter, to intercept.
func gitOpsServer(t *testing.T, repo *fakegithub.Repo, calls *atomic.Int64, intercept func(n int64, w http.ResponseWriter, r *http.Request)) (assistant, intruder *mcp.ClientSession) {
	t.Helper()
	return gitOpsServerWith(t, repo, calls, intercept, "clusters/production/workflows", "main", slog.Default())
}

// gitOpsServerWith is gitOpsServer with the GitHub directory, branch and logger chosen.
func gitOpsServerWith(t *testing.T, repo *fakegithub.Repo, calls *atomic.Int64, intercept func(n int64, w http.ResponseWriter, r *http.Request), dir, branch string, logger *slog.Logger) (assistant, intruder *mcp.ClientSession) {
	t.Helper()
	gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { intercept(calls.Add(1), w, r) }))
	t.Cleanup(gh.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("token"), 0o600))
	srv, err := authoring.NewGitOps(authoring.GitHub{API: gh.URL, TokenFile: tokenFile, Owner: "example", Repo: "gitops", Branch: branch, Dir: dir}, nil, testNS, toolHosts, 0, logger)
	require.NoError(t, err)
	web := httptest.NewServer(srv.Handler(authoring.Tokens{"assistant-token": "assistant", "intruder-token": "intruder"}.Verify))
	t.Cleanup(web.Close)
	return connect(t, web.URL, "assistant-token"), connect(t, web.URL, "intruder-token")
}

// Whichever GitHub call fails, the open pull request holds the whole old change or the whole
// new one, and trying again lands the new one on the same pull request.
func TestAFailedGitHubCallKeepsTheOpenPullRequest(t *testing.T) {
	every := func(minutes string) string { return strings.Replace(watch, "*/10", minutes, 1) }
	for name, tc := range map[string]struct {
		merged bool
		tool   string
		args   map[string]any
		want   string
	}{
		"a new version of a watch that was never merged": {tool: "proposeWorkflow", args: map[string]any{"yaml": every("*/7")}, want: "*/7"},
		"a new version of a merged watch":                {merged: true, tool: "proposeWorkflow", args: map[string]any{"yaml": every("*/7")}, want: "*/7"},
		"the removal of a merged watch":                  {merged: true, tool: "deleteWorkflow", args: map[string]any{"name": "jira-dashboard-watch"}},
	} {
		t.Run(name, func(t *testing.T) {
			for fail := int64(1); ; fail++ {
				repo := fakegithub.New("example", "gitops", "main", "token")
				var calls atomic.Int64
				var armed atomic.Bool
				var failed string
				assistant, _ := gitOpsServer(t, repo, &calls, func(n int64, w http.ResponseWriter, r *http.Request) {
					if armed.Load() && n == fail {
						failed = r.Method + " " + r.URL.Path
						http.Error(w, `{"message": "try later"}`, http.StatusForbidden)
						return
					}
					repo.ServeHTTP(w, r)
				})
				propose := func(yaml string) {
					_, msg := call(t, assistant, "proposeWorkflow", map[string]any{"yaml": yaml})
					require.Empty(t, msg)
				}
				if tc.merged {
					propose(watch)
					require.NoError(t, repo.Merge(1))
				}
				propose(every("*/5"))
				before, _ := repo.File(watchBranch, watchFile)
				pulls := len(repo.Pulls())

				calls.Store(0)
				armed.Store(true)
				_, msg := call(t, assistant, tc.tool, tc.args)
				armed.Store(false)
				if failed == "" {
					require.Empty(t, msg)
					require.Greater(t, fail, int64(1))
					return
				}
				require.NotEmpty(t, msg, failed)
				holdsNew := func() bool {
					content, ok := repo.File(watchBranch, watchFile)
					return ok == (tc.want != "") && strings.Contains(content, tc.want)
				}
				after, _ := repo.File(watchBranch, watchFile)
				require.True(t, after == before || holdsNew(), "%s failed and the pull request holds %q", failed, after)
				require.True(t, repo.Pulls()[pulls-1].Open, failed)

				_, msg = call(t, assistant, tc.tool, tc.args)
				require.Empty(t, msg, failed)
				require.True(t, holdsNew(), failed)
				require.Len(t, repo.Pulls(), pulls, failed)
			}
		})
	}
}

// Whenever another agent's file of the same name merges during a proposal, the proposal is
// refused or its pull request conflicts, so merging it can't replace that file.
func TestAProposalNeverReplacesAFileMergedMeanwhile(t *testing.T) {
	for after := int64(1); ; after++ {
		repo := fakegithub.New("example", "gitops", "main", "token")
		var calls atomic.Int64
		var armed, merged atomic.Bool
		assistant, intruder := gitOpsServer(t, repo, &calls, func(n int64, w http.ResponseWriter, r *http.Request) {
			repo.ServeHTTP(w, r)
			if armed.Load() && n == after {
				merged.Store(repo.Merge(1) == nil)
			}
		})
		_, msg := call(t, intruder, "proposeWorkflow", map[string]any{"yaml": watch})
		require.Empty(t, msg)
		theirs, _ := repo.File(repo.Pulls()[0].Head, watchFile)

		calls.Store(0)
		armed.Store(true)
		_, msg = call(t, assistant, "proposeWorkflow", map[string]any{"yaml": strings.Replace(watch, "*/10", "*/5", 1)})
		if !merged.Load() {
			require.Empty(t, msg)
			require.Greater(t, after, int64(1))
			return
		}
		if msg == "" {
			require.ErrorContains(t, repo.Merge(2), "conflict", "merged after call %d", after)
		}
		got, _ := repo.File("main", watchFile)
		require.Equal(t, theirs, got, "merged after call %d", after)
	}
}

// A verifier that names no agent fails the call closed, before any tool runs. A tokens file
// may map a token to "", which is a valid label value.
func TestACallThatNamesNoAgentIsRefused(t *testing.T) {
	srv, err := authoring.NewGitOps(authoring.GitHub{API: "https://api.github.com/"}, nil, testNS, nil, 0, slog.Default())
	require.NoError(t, err)
	web := httptest.NewServer(srv.Handler(authoring.Tokens{"anonymous-token": ""}.Verify))
	t.Cleanup(web.Close)
	_, msg := call(t, connect(t, web.URL, "anonymous-token"), "compileWorkflow", map[string]any{"yaml": watch})
	require.Contains(t, msg, "no authenticated agent")
}

// A file in the repository gets a digest only when it compiles and the Workflow's CRD schema
// accepts it, as a proposed one must. The compiler accepts these empty parallel branches,
// and the schema refuses them.
func TestGitOpsModeReadsOnlyWhatTheSchemaAccepts(t *testing.T) {
	repo := fakegithub.New("example", "gitops", "main", "token")
	gh := httptest.NewServer(repo)
	t.Cleanup(gh.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("token"), 0o600))
	srv, err := authoring.NewGitOps(authoring.GitHub{API: gh.URL, TokenFile: tokenFile, Owner: "example", Repo: "gitops", Branch: "main", Dir: "workflows"}, nil, testNS, toolHosts, 0, slog.Default())
	require.NoError(t, err)
	web := httptest.NewServer(srv.Handler(authoring.Tokens{"assistant-token": "assistant"}.Verify))
	t.Cleanup(web.Close)

	api := gh.URL + "/"
	client, err := github.NewClient(github.WithURLs(&api, nil), github.WithAuthToken("token"))
	require.NoError(t, err)
	_, _, err = client.Repositories.CreateFile(t.Context(), "example", "gitops", "workflows/empty-branches.yaml", &github.RepositoryContentFileOptions{
		Message: new("Add empty-branches"), Branch: new("main"), Content: []byte(`
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: empty-branches
  labels: {kworkflow.dev/authored-by: assistant}
spec:
  start: fan
  stages:
    fan:
      parallel:
        branches: [{steps: []}, {steps: []}]
      next: [{to: end}]
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: empty-branches
  labels: {kworkflow.dev/authored-by: assistant}
spec:
  workflowRef: {name: empty-branches}
  sources: [{schedule: {cron: "*/10 * * * *"}}]
`)})
	require.NoError(t, err)

	mine := list(t, connect(t, web.URL, "assistant-token"))
	require.Equal(t, []authoring.Receipt{{Name: "empty-branches", State: authoring.StateMerged}}, mine.Items, "a merged file the API server refuses has no digest")
}

// mergeWatch proposes yaml through cs and merges the pull request it opens.
func mergeWatch(t *testing.T, repo *fakegithub.Repo, cs *mcp.ClientSession, yaml string) {
	t.Helper()
	_, msg := call(t, cs, "proposeWorkflow", map[string]any{"yaml": yaml})
	require.Empty(t, msg)
	require.NoError(t, repo.Merge(len(repo.Pulls())))
}

// lockedBuffer is a bytes.Buffer safe for the server's logger goroutine.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A file whose contents cannot be decoded is skipped and logged, so the
// agent's merged watch still lists.
func TestGitOpsListSkipsAnUndecodableFile(t *testing.T) {
	repo := fakegithub.New("example", "gitops", "main", "token")
	var calls atomic.Int64
	var armed atomic.Bool
	var logs lockedBuffer
	assistant, intruder := gitOpsServerWith(t, repo, &calls, func(n int64, w http.ResponseWriter, r *http.Request) {
		if armed.Load() && strings.HasSuffix(r.URL.Path, "/contents/clusters/production/workflows/bad.yaml") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "file", "name": "bad.yaml", "path": "clusters/production/workflows/bad.yaml", "sha": "0000000000000000000000000000000000000000", "encoding": "none", "content": ""})
			return
		}
		repo.ServeHTTP(w, r)
	}, "clusters/production/workflows", "main", slog.New(slog.NewTextHandler(&logs, nil)))
	mergeWatch(t, repo, assistant, watch)
	mergeWatch(t, repo, intruder, strings.ReplaceAll(watch, "jira-dashboard-watch", "bad"))

	armed.Store(true)
	mine := list(t, assistant)
	require.Len(t, mine.Items, 1)
	require.Equal(t, "jira-dashboard-watch", mine.Items[0].Name)
	require.Equal(t, authoring.StateMerged, mine.Items[0].State)
	require.Contains(t, logs.String(), "skipping undecodable file")
	require.Contains(t, logs.String(), "clusters/production/workflows/bad.yaml")
}

// A contents failure other than an undecodable body, here a 503, fails the list.
func TestGitOpsListFailsOnAContentsError(t *testing.T) {
	repo := fakegithub.New("example", "gitops", "main", "token")
	var calls atomic.Int64
	var armed atomic.Bool
	assistant, intruder := gitOpsServer(t, repo, &calls, func(n int64, w http.ResponseWriter, r *http.Request) {
		if armed.Load() && strings.HasSuffix(r.URL.Path, "/contents/clusters/production/workflows/bad.yaml") {
			http.Error(w, `{"message": "try later"}`, http.StatusServiceUnavailable)
			return
		}
		repo.ServeHTTP(w, r)
	})
	mergeWatch(t, repo, assistant, watch)
	mergeWatch(t, repo, intruder, strings.ReplaceAll(watch, "jira-dashboard-watch", "bad"))

	armed.Store(true)
	res, err := assistant.CallTool(t.Context(), &mcp.CallToolParams{Name: "listMine", Arguments: map[string]any{}})
	require.NoError(t, err)
	require.True(t, res.IsError, res.Content)
}

// With many other agents' files merged, a second listMine reuses the cache
// for every unchanged file, and a changed file is re-read on its new SHA.
func TestGitOpsListCachesUnchangedFiles(t *testing.T) {
	repo := fakegithub.New("example", "gitops", "main", "token")
	var calls, contents atomic.Int64
	assistant, intruder := gitOpsServer(t, repo, &calls, func(n int64, w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/contents/") {
			contents.Add(1)
		}
		repo.ServeHTTP(w, r)
	})
	mergeWatch(t, repo, assistant, watch)
	for i := range 50 {
		mergeWatch(t, repo, intruder, strings.ReplaceAll(watch, "jira-dashboard-watch", fmt.Sprintf("other-%02d", i)))
	}

	calls.Store(0)
	contents.Store(0)
	first := list(t, assistant)
	require.Len(t, first.Items, 1)
	require.Equal(t, "jira-dashboard-watch", first.Items[0].Name)

	calls.Store(0)
	contents.Store(0)
	second := list(t, assistant)
	require.Equal(t, first, second)
	require.LessOrEqual(t, calls.Load(), int64(8), "head, trees and the pull-request page only")
	require.Zero(t, contents.Load(), "no file is fetched again")

	mergeWatch(t, repo, assistant, strings.Replace(watch, "report the changes", "report the changes again", 1))
	calls.Store(0)
	contents.Store(0)
	third := list(t, assistant)
	require.Len(t, third.Items, 1)
	require.NotEqual(t, first.Items[0].Digest, third.Items[0].Digest)
	require.Equal(t, int64(1), contents.Load(), "only the changed file is re-read")
}

// The directory is cleaned before the tree call, so a trailing slash and the
// root spellings all find the same merged watch.
func TestGitOpsListFindsAWatchInEachDirectorySpelling(t *testing.T) {
	for _, dir := range []string{"watches", "watches/", ".", "", "a#b", "100%"} {
		t.Run(fmt.Sprintf("directory %q", dir), func(t *testing.T) {
			repo := fakegithub.New("example", "gitops", "main", "token")
			var calls atomic.Int64
			assistant, _ := gitOpsServerWith(t, repo, &calls, func(n int64, w http.ResponseWriter, r *http.Request) {
				repo.ServeHTTP(w, r)
			}, dir, "main", slog.Default())
			mergeWatch(t, repo, assistant, watch)
			mine := list(t, assistant)
			require.Len(t, mine.Items, 1)
			require.Equal(t, "jira-dashboard-watch", mine.Items[0].Name)
			require.Equal(t, authoring.StateMerged, mine.Items[0].State)
		})
	}
}

// A leading slash is cleaned the same way, so a watch merged through a
// server on watches lists through a second server on /watches.
func TestGitOpsListReturnsForASlashedDirectory(t *testing.T) {
	repo := fakegithub.New("example", "gitops", "main", "token")
	var calls atomic.Int64
	serve := func(n int64, w http.ResponseWriter, r *http.Request) { repo.ServeHTTP(w, r) }
	assistant, _ := gitOpsServerWith(t, repo, &calls, serve, "watches", "main", slog.Default())
	mergeWatch(t, repo, assistant, watch)
	slashed, _ := gitOpsServerWith(t, repo, &calls, serve, "/watches", "main", slog.Default())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	res, err := slashed.CallTool(ctx, &mcp.CallToolParams{Name: "listMine", Arguments: map[string]any{}})
	require.NoError(t, err)
	require.False(t, res.IsError, res.Content)
	var mine authoring.Mine
	data, _ := json.Marshal(res.StructuredContent)
	require.NoError(t, json.Unmarshal(data, &mine))
	require.Len(t, mine.Items, 1)
	require.Equal(t, "jira-dashboard-watch", mine.Items[0].Name)
	require.Equal(t, authoring.StateMerged, mine.Items[0].State)
}

// An empty repository answers 409 for a tree lookup and a missing branch 404;
// both list as empty.
func TestGitOpsListIsEmptyForAnEmptyRepositoryAndAMissingBranch(t *testing.T) {
	t.Run("an empty repository", func(t *testing.T) {
		repo := fakegithub.NewEmpty("example", "gitops", "main", "token")
		var calls atomic.Int64
		assistant, _ := gitOpsServer(t, repo, &calls, func(n int64, w http.ResponseWriter, r *http.Request) {
			repo.ServeHTTP(w, r)
		})
		require.Empty(t, list(t, assistant).Items)
	})
	t.Run("a missing branch", func(t *testing.T) {
		repo := fakegithub.New("example", "gitops", "main", "token")
		var calls atomic.Int64
		assistant, _ := gitOpsServerWith(t, repo, &calls, func(n int64, w http.ResponseWriter, r *http.Request) {
			repo.ServeHTTP(w, r)
		}, "clusters/production/workflows", "missing", slog.Default())
		require.Empty(t, list(t, assistant).Items)
	})
}

// A truncated tree could hide watches, so the list fails instead of
// reporting a short list.
func TestGitOpsListFailsOnATruncatedTree(t *testing.T) {
	repo := fakegithub.New("example", "gitops", "main", "token")
	var calls atomic.Int64
	var armed atomic.Bool
	assistant, _ := gitOpsServer(t, repo, &calls, func(n int64, w http.ResponseWriter, r *http.Request) {
		if armed.Load() && strings.Contains(r.URL.Path, "/git/trees/") {
			rec := httptest.NewRecorder()
			repo.ServeHTTP(rec, r)
			if rec.Code == http.StatusOK {
				var body map[string]any
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
					repo.ServeHTTP(w, r)
					return
				}
				body["truncated"] = true
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(body)
				return
			}
		}
		repo.ServeHTTP(w, r)
	})
	mergeWatch(t, repo, assistant, watch)

	armed.Store(true)
	res, err := assistant.CallTool(t.Context(), &mcp.CallToolParams{Name: "listMine", Arguments: map[string]any{}})
	require.NoError(t, err)
	require.True(t, res.IsError, res.Content)
}

// If a merge lands between the tree call and the contents call, the
// contents reply's SHA differs from the tree entry's, so the changed
// digest is not cached under the tree entry's SHA. After a revert to
// the tree's version, the list reads the file again instead of serving
// that wrong digest.
func TestGitOpsListDoesNotCacheAFileChangedBetweenTreeAndContents(t *testing.T) {
	repo := fakegithub.New("example", "gitops", "main", "token")
	var calls atomic.Int64
	var armed atomic.Bool
	var pending atomic.Int32
	assistant, _ := gitOpsServer(t, repo, &calls, func(n int64, w http.ResponseWriter, r *http.Request) {
		repo.ServeHTTP(w, r)
		if armed.Load() && pending.Load() != 0 && strings.HasSuffix(r.URL.Path, "/git/trees/main:clusters/production/workflows") {
			armed.Store(false)
			_ = repo.Merge(int(pending.Swap(0)))
		}
	})
	changed := strings.Replace(watch, "report the changes", "report the changes again", 1)
	changedAgain := strings.Replace(changed, "report the changes again", "report the changes again and again", 1)
	mergeWatch(t, repo, assistant, watch)
	require.Len(t, list(t, assistant).Items, 1)
	mergeWatch(t, repo, assistant, changed)

	_, msg := call(t, assistant, "proposeWorkflow", map[string]any{"yaml": changedAgain})
	require.Empty(t, msg)
	pending.Store(int32(len(repo.Pulls())))
	armed.Store(true)
	mid := list(t, assistant)
	require.Len(t, mid.Items, 1)

	mergeWatch(t, repo, assistant, changed)
	again := list(t, assistant)
	require.Len(t, again.Items, 1)
	require.NotEqual(t, mid.Items[0].Digest, again.Items[0].Digest)
}
