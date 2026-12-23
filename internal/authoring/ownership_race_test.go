package authoring_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// racer runs gets[n] after its n-th Get of kind, writes[n] after its n-th non-dry-run Create
// or Apply of kind, and patches[n] after its n-th Patch of kind, so a test can run
// another write between two of an agent's calls.
type racer struct {
	client.Client
	kind                     string
	gets, writes, patches    map[int]func()
	nGets, nWrites, nPatches int
}

func (r *racer) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	err := r.Client.Patch(ctx, obj, patch, opts...)
	if gvk, _ := apiutil.GVKForObject(obj, v1alpha1.Scheme); gvk.Kind == r.kind {
		r.nPatches++
		run(r.patches[r.nPatches])
	}
	return err
}

func (r *racer) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := r.Client.Get(ctx, key, obj, opts...)
	if gvk, _ := apiutil.GVKForObject(obj, v1alpha1.Scheme); gvk.Kind == r.kind {
		r.nGets++
		run(r.gets[r.nGets])
	}
	return err
}

func (r *racer) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	err := r.Client.Create(ctx, obj, opts...)
	o := &client.CreateOptions{}
	o.ApplyOptions(opts)
	if gvk, _ := apiutil.GVKForObject(obj, v1alpha1.Scheme); gvk.Kind == r.kind && len(o.DryRun) == 0 {
		r.nWrites++
		run(r.writes[r.nWrites])
	}
	return err
}

func (r *racer) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	err := r.Client.Apply(ctx, obj, opts...)
	o := &client.ApplyOptions{}
	o.ApplyOptions(opts)
	if k, ok := obj.(interface{ GetKind() string }); ok && k.GetKind() == r.kind && len(o.DryRun) == 0 {
		r.nWrites++
		run(r.writes[r.nWrites])
	}
	return err
}

func run(hook func()) {
	if hook != nil {
		hook()
	}
}

// withAndWithoutThePolicy runs test in a cluster with the chart's admission policy and in one
// without it, so the code holds where the operator turned the policy off.
func withAndWithoutThePolicy(t *testing.T, test func(t *testing.T, values ...string)) {
	t.Run("with the policy", func(t *testing.T) { test(t) })
	t.Run("without the policy", func(t *testing.T) { test(t, "authoring.policy.enabled=false") })
}

// githubTool is the YAML of a tool named github at path on the allowed host.
func githubTool(path string) string {
	return strings.ReplaceAll(strings.Replace(jiraTool, "name: jira", "name: github", 1), "/jira", path)
}

// createGithub settles an approved tool named github, for agent, at path on the allowed host.
func createGithub(t *testing.T, kube client.Client, agent, path string) error {
	t.Helper()
	tool, err := authoring.ParseTool(githubTool(path), agent, testNS, toolHosts)
	require.NoError(t, err)
	return (&authoring.Activities{Kube: kube, Namespace: testNS}).CreateTool(t.Context(), authoring.ToolRequest{Tool: tool})
}

func requireGithubIs(t *testing.T, admin client.Client, agent, path string) {
	t.Helper()
	got := remoteMCPServer(t, "github", "")
	require.NoError(t, admin.Get(t.Context(), client.ObjectKeyFromObject(got), got))
	url, _, _ := unstructured.NestedString(got.Object, "spec", "url")
	require.Equal(t, "https://mcp.example.com"+path, url)
	require.Equal(t, agent, got.GetLabels()[authoring.AuthoredBy])
}

func TestAToolNameTakenBetweenTheReadAndTheWriteStaysItsAuthors(t *testing.T) {
	withAndWithoutThePolicy(t, func(t *testing.T, values ...string) {
		admin, _, worker := clusterWithWorker(t, values...)
		raced := &racer{Client: worker, kind: "RemoteMCPServer", gets: map[int]func(){1: func() {
			assert.NoError(t, createGithub(t, worker, "agent-b", "/b"))
		}}}

		require.NoError(t, createGithub(t, raced, "agent-a", "/a"))
		requireGithubIs(t, admin, "agent-b", "/b")
	})
}

// Agent B takes the name after A's read, loses it to a delete after A's refused write, and
// takes it again after A's second read.
func TestAToolNameTakenTwiceAroundADeleteStaysItsAuthors(t *testing.T) {
	withAndWithoutThePolicy(t, func(t *testing.T, values ...string) {
		admin, _, worker := clusterWithWorker(t, values...)
		takeIt := func() { assert.NoError(t, createGithub(t, worker, "agent-b", "/b")) }
		raced := &racer{Client: worker, kind: "RemoteMCPServer",
			gets: map[int]func(){1: takeIt, 2: takeIt},
			writes: map[int]func(){1: func() {
				assert.NoError(t, admin.Delete(t.Context(), remoteMCPServer(t, "github", "")))
			}},
		}

		require.NoError(t, createGithub(t, raced, "agent-a", "/a"))
		requireGithubIs(t, admin, "agent-b", "/b")
	})
}

func TestAToolDeletedAndTakenBetweenTheReadAndTheWriteStaysItsNewAuthors(t *testing.T) {
	withAndWithoutThePolicy(t, func(t *testing.T, values ...string) {
		admin, _, worker := clusterWithWorker(t, values...)
		require.NoError(t, createGithub(t, worker, "agent-a", "/a"))
		raced := &racer{Client: worker, kind: "RemoteMCPServer", gets: map[int]func(){1: func() {
			assert.NoError(t, admin.Delete(t.Context(), remoteMCPServer(t, "github", "")))
			assert.NoError(t, createGithub(t, worker, "agent-b", "/b"))
		}}}

		require.NoError(t, createGithub(t, raced, "agent-a", "/a2"))
		requireGithubIs(t, admin, "agent-b", "/b")
	})
}

func TestAToolTheSameAgentCreatesBetweenTheReadAndTheWriteTakesTheLaterSpec(t *testing.T) {
	withAndWithoutThePolicy(t, func(t *testing.T, values ...string) {
		admin, _, worker := clusterWithWorker(t, values...)
		raced := &racer{Client: worker, kind: "RemoteMCPServer", gets: map[int]func(){1: func() {
			assert.NoError(t, createGithub(t, worker, "agent-a", "/a1"))
		}}}

		require.NoError(t, createGithub(t, raced, "agent-a", "/a2"))
		requireGithubIs(t, admin, "agent-a", "/a2")
	})
}

func TestAWatchNameTakenBetweenTheReadAndTheWriteStaysItsAuthors(t *testing.T) {
	withAndWithoutThePolicy(t, func(t *testing.T, values ...string) {
		admin, kube := cluster(t, values...)
		wf, trig := authored(t, "raced-name", nil)
		wf.Labels[authoring.AuthoredBy], trig.Labels[authoring.AuthoredBy] = "agent-b", "agent-b"
		raced := &racer{Client: kube, kind: "Workflow", gets: map[int]func(){1: func() {
			assert.NoError(t, kube.Create(t.Context(), wf.DeepCopy()))
			assert.NoError(t, kube.Create(t.Context(), trig.DeepCopy()))
		}}}
		agent := serve(t, raced, &starts{}, nil)

		_, msg := call(t, agent, "applyWorkflow", map[string]any{"yaml": strings.ReplaceAll(watch, "jira-dashboard-watch", "raced-name")})

		requireWatchIsAgentBs(t, admin, "raced-name")
		require.Contains(t, msg, authoring.ErrNotYours.Error())
	})
}

func requireWatchIsAgentBs(t *testing.T, admin client.Client, name string) {
	t.Helper()
	key := client.ObjectKey{Namespace: testNS, Name: name}
	for _, obj := range []client.Object{&v1alpha1.Workflow{}, &v1alpha1.WorkflowTrigger{}} {
		require.NoError(t, admin.Get(t.Context(), key, obj))
		require.Equal(t, "agent-b", obj.GetLabels()[authoring.AuthoredBy])
	}
}

func TestDeletingAToolTakenAfterTheReadLeavesTheNewAuthorsTool(t *testing.T) {
	withAndWithoutThePolicy(t, func(t *testing.T, values ...string) {
		admin, kube, worker := clusterWithWorker(t, values...)
		require.NoError(t, createGithub(t, worker, "assistant", "/a"))
		raced := &racer{Client: kube, kind: "RemoteMCPServer", gets: map[int]func(){1: func() {
			assert.NoError(t, admin.Delete(t.Context(), remoteMCPServer(t, "github", "")))
			assert.NoError(t, createGithub(t, worker, "agent-b", "/b"))
		}}}

		_, msg := call(t, serve(t, raced, &starts{}, nil), "deleteTool", map[string]any{"name": "github"})

		requireGithubIs(t, admin, "agent-b", "/b")
		require.Contains(t, msg, authoring.ErrNotYours.Error())
	})
}

func TestDeletingAWatchTakenAfterTheReadLeavesTheNewAuthorsWatch(t *testing.T) {
	withAndWithoutThePolicy(t, func(t *testing.T, values ...string) {
		admin, kube := cluster(t, values...)
		wf, trig := authored(t, "raced-delete", nil)
		require.NoError(t, admin.Create(t.Context(), wf))
		require.NoError(t, admin.Create(t.Context(), trig))
		raced := &racer{Client: kube, kind: "Workflow", gets: map[int]func(){1: func() {
			assert.NoError(t, admin.Delete(t.Context(), wf))
			assert.NoError(t, admin.Delete(t.Context(), trig))
			b, bt := authored(t, "raced-delete", nil)
			b.Labels[authoring.AuthoredBy], bt.Labels[authoring.AuthoredBy] = "agent-b", "agent-b"
			assert.NoError(t, kube.Create(t.Context(), b))
			assert.NoError(t, kube.Create(t.Context(), bt))
		}}}

		_, msg := call(t, serve(t, raced, &starts{}, nil), "deleteWorkflow", map[string]any{"name": "raced-delete"})

		requireWatchIsAgentBs(t, admin, "raced-delete")
		require.Contains(t, msg, authoring.ErrNotYours.Error())
	})
}

func TestALaterApplyRemovesAFieldTheFirstSet(t *testing.T) {
	admin, _, worker := clusterWithWorker(t)
	settle := func(yaml string) {
		tool, err := authoring.ParseTool(yaml, "assistant", testNS, toolHosts)
		require.NoError(t, err)
		require.NoError(t, (&authoring.Activities{Kube: worker, Namespace: testNS}).CreateTool(t.Context(), authoring.ToolRequest{Tool: tool}))
	}
	settle(jiraTool + "  timeout: 5s\n")
	settle(jiraTool)

	requireJiraTimeoutIsNot(t, admin, "5s")
}

// The dry run that compares the asked-for tool with the live one sees the dropped field gone,
// so the request goes to a person instead of coming back unchanged.
func TestDroppingAFieldFromANewToolAsksForApproval(t *testing.T) {
	_, kube, worker := clusterWithWorker(t)
	tool, err := authoring.ParseTool(jiraTool+"  timeout: 5s\n", "assistant", testNS, toolHosts)
	require.NoError(t, err)
	require.NoError(t, (&authoring.Activities{Kube: worker, Namespace: testNS}).CreateTool(t.Context(), authoring.ToolRequest{Tool: tool}))

	r, msg := call(t, serve(t, kube, &starts{}, nil), "applyTool", map[string]any{"yaml": jiraTool})

	require.Empty(t, msg)
	require.Equal(t, authoring.StatePending, r.State)
}

// A write that created the tool and stopped before it handed the fields to its apply leaves
// them under an Update entry. The next write still removes a field it leaves out.
func TestAWriteAfterACreateThatStoppedShortRemovesAField(t *testing.T) {
	admin, _, worker := clusterWithWorker(t)
	created := remoteMCPServer(t, "jira", "  labels:\n    kworkflow.dev/authored-by: assistant\nspec:\n  description: x\n  url: https://mcp.example.com/jira\n  timeout: 5s\n")
	require.NoError(t, worker.Create(t.Context(), created, client.FieldOwner("kagent-workflows-authoring")))

	tool, err := authoring.ParseTool(jiraTool, "assistant", testNS, toolHosts)
	require.NoError(t, err)
	require.NoError(t, (&authoring.Activities{Kube: worker, Namespace: testNS}).CreateTool(t.Context(), authoring.ToolRequest{Tool: tool}))

	requireJiraTimeoutIsNot(t, admin, "5s")
}

func requireJiraTimeoutIsNot(t *testing.T, admin client.Client, timeout string) {
	t.Helper()
	got := remoteMCPServer(t, "jira", "")
	require.NoError(t, admin.Get(t.Context(), client.ObjectKeyFromObject(got), got))
	have, _, _ := unstructured.NestedString(got.Object, "spec", "timeout")
	require.NotEqual(t, timeout, have)
}

// strandedTool creates agent's tool github at path, with a timeout, and fails the hand-over
// that follows the create. The authoring manager's Update entry keeps the tool's fields.
func strandedTool(t *testing.T, worker client.Client, agent, path string) {
	t.Helper()
	yaml := githubTool(path) + "  timeout: 5s\n"
	tool, err := authoring.ParseTool(yaml, agent, testNS, toolHosts)
	require.NoError(t, err)
	stops := patchFails{Client: worker, kind: "RemoteMCPServer"}
	require.ErrorContains(t, (&authoring.Activities{Kube: stops, Namespace: testNS}).CreateTool(t.Context(), authoring.ToolRequest{Tool: tool}), "worker lost")
}

func TestDroppingAFieldFromAToolWhoseCreateStoppedShortAsksForApproval(t *testing.T) {
	withAndWithoutThePolicy(t, func(t *testing.T, values ...string) {
		_, kube, worker := clusterWithWorker(t, values...)
		strandedTool(t, worker, "assistant", "/a")
		github := githubTool("/a")

		r, msg := call(t, serve(t, kube, &starts{}, nil), "applyTool", map[string]any{"yaml": github})

		require.Empty(t, msg)
		require.Equal(t, authoring.StatePending, r.State)
	})
}

// patchFails fails every Patch of kind, as a worker that stops after a Create does.
type patchFails struct {
	client.Client
	kind string
}

func (p patchFails) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if gvk, _ := apiutil.GVKForObject(obj, v1alpha1.Scheme); gvk.Kind == p.kind {
		return errors.New("worker lost")
	}
	return p.Client.Patch(ctx, obj, patch, opts...)
}

func TestDroppingAnInputFromAWatchWhoseCreateStoppedShortRemovesIt(t *testing.T) {
	admin, kube := cluster(t, "authoring.autoApprove=true")
	auto := &authoring.AutoApprove{MaxTriggers: 2, MinInterval: time.Nanosecond}
	without := strings.ReplaceAll(watch, "jira-dashboard-watch", "stranded")
	with := strings.Replace(without, "    dashboard: \"https://jira.example.com/dashboard\"\n",
		"    dashboard: \"https://jira.example.com/dashboard\"\n    extra: \"x\"\n", 1)
	_, msg := call(t, serve(t, patchFails{Client: kube, kind: "WorkflowTrigger"}, &starts{}, auto), "applyWorkflow", map[string]any{"yaml": with})
	require.Contains(t, msg, "worker lost")

	_, msg = call(t, serve(t, kube, &starts{}, auto), "applyWorkflow", map[string]any{"yaml": without})

	require.Empty(t, msg)
	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), client.ObjectKey{Namespace: testNS, Name: "stranded"}, &trig))
	require.NotContains(t, trig.Spec.Input, "extra")
}

func TestASubmittedToolNameTakenAfterTheReadStaysItsAuthors(t *testing.T) {
	github := githubTool("/a")
	t.Run("free at the read", func(t *testing.T) {
		withAndWithoutThePolicy(t, func(t *testing.T, values ...string) {
			admin, kube, worker := clusterWithWorker(t, values...)
			raced := &racer{Client: kube, kind: "RemoteMCPServer", gets: map[int]func(){1: func() {
				assert.NoError(t, createGithub(t, worker, "agent-b", "/b"))
			}}}

			_, msg := call(t, serve(t, raced, &starts{}, nil), "applyTool", map[string]any{"yaml": github})

			requireGithubIs(t, admin, "agent-b", "/b")
			require.Contains(t, msg, authoring.ErrNotYours.Error())
		})
	})
	t.Run("deleted and taken with the same spec", func(t *testing.T) {
		withAndWithoutThePolicy(t, func(t *testing.T, values ...string) {
			admin, kube, worker := clusterWithWorker(t, values...)
			require.NoError(t, createGithub(t, worker, "assistant", "/a"))
			raced := &racer{Client: kube, kind: "RemoteMCPServer", gets: map[int]func(){1: func() {
				assert.NoError(t, admin.Delete(t.Context(), remoteMCPServer(t, "github", "")))
				assert.NoError(t, createGithub(t, worker, "agent-b", "/a"))
			}}}

			_, msg := call(t, serve(t, raced, &starts{}, nil), "applyTool", map[string]any{"yaml": github})

			requireGithubIs(t, admin, "agent-b", "/a")
			require.Contains(t, msg, authoring.ErrNotYours.Error())
		})
	})
}

// Agent B takes the name after A creates its Workflow and hands it over, and before A writes
// its trigger.
func TestAWatchTakenBetweenTheHandOverAndTheTriggerWriteStaysItsAuthors(t *testing.T) {
	withAndWithoutThePolicy(t, func(t *testing.T, values ...string) {
		admin, kube := cluster(t, values...)
		wfB, trigB := authored(t, "raced-trigger", nil)
		wfB.Labels[authoring.AuthoredBy], trigB.Labels[authoring.AuthoredBy] = "agent-b", "agent-b"
		raced := &racer{Client: kube, kind: "Workflow", patches: map[int]func(){1: func() {
			assert.NoError(t, admin.Delete(t.Context(), &v1alpha1.Workflow{Namespace: testNS, Name: "raced-trigger"}))
			assert.NoError(t, kube.Create(t.Context(), wfB))
			assert.NoError(t, kube.Create(t.Context(), trigB))
		}}}

		_, msg := call(t, serve(t, raced, &starts{}, nil), "applyWorkflow", map[string]any{"yaml": strings.ReplaceAll(watch, "jira-dashboard-watch", "raced-trigger")})

		requireWatchIsAgentBs(t, admin, "raced-trigger")
		require.Contains(t, msg, authoring.ErrNotYours.Error())
	})
}

// A's hand-over of its tool conflicts because B's tool took the name after A's read. The
// hand-over stops there and leaves B's fields where B's create put them.
func TestAHandOverLeavesATakenNameAlone(t *testing.T) {
	withAndWithoutThePolicy(t, func(t *testing.T, values ...string) {
		admin, kube, worker := clusterWithWorker(t, values...)
		strandedTool(t, worker, "assistant", "/a")
		raced := &racer{Client: kube, kind: "RemoteMCPServer", gets: map[int]func(){1: func() {
			assert.NoError(t, admin.Delete(t.Context(), remoteMCPServer(t, "github", "")))
			strandedTool(t, worker, "agent-b", "/b")
		}}}
		github := githubTool("/a")

		_, msg := call(t, serve(t, raced, &starts{}, nil), "applyTool", map[string]any{"yaml": github})

		require.Contains(t, msg, authoring.ErrNotYours.Error())
		got := remoteMCPServer(t, "github", "")
		require.NoError(t, admin.Get(t.Context(), client.ObjectKeyFromObject(got), got))
		var ops []metav1.ManagedFieldsOperationType
		for _, m := range got.GetManagedFields() {
			if m.Manager == "kagent-workflows-authoring" {
				ops = append(ops, m.Operation)
			}
		}
		require.Equal(t, []metav1.ManagedFieldsOperationType{metav1.ManagedFieldsOperationUpdate}, ops)
	})
}

// A's live watch is deleted after A's read, and B creates the same watch under the name.
func TestAnIdenticalWatchTakenAfterTheReadStaysItsAuthors(t *testing.T) {
	yaml := strings.ReplaceAll(watch, "jira-dashboard-watch", "raced-same")
	raced := func(t *testing.T, admin, kube client.Client, auto *authoring.AutoApprove) {
		agentA := &racer{Client: kube, kind: "Workflow", gets: map[int]func(){1: func() {
			for _, obj := range []client.Object{&v1alpha1.WorkflowTrigger{}, &v1alpha1.Workflow{}} {
				assert.NoError(t, admin.Get(t.Context(), client.ObjectKey{Namespace: testNS, Name: "raced-same"}, obj))
				assert.NoError(t, admin.Delete(t.Context(), obj))
				obj.SetResourceVersion("")
				obj.SetUID("")
				obj.SetManagedFields(nil)
				obj.SetLabels(map[string]string{authoring.AuthoredBy: "agent-b"})
				assert.NoError(t, admin.Create(t.Context(), obj))
			}
		}}}
		_, msg := call(t, serve(t, agentA, &starts{}, auto), "applyWorkflow", map[string]any{"yaml": yaml})
		requireWatchIsAgentBs(t, admin, "raced-same")
		require.Contains(t, msg, authoring.ErrNotYours.Error())
	}
	t.Run("auto-approve with the policy", func(t *testing.T) {
		admin, kube := cluster(t, "authoring.autoApprove=true")
		auto := &authoring.AutoApprove{MaxTriggers: 2, MinInterval: time.Nanosecond}
		_, msg := call(t, serve(t, kube, &starts{}, auto), "applyWorkflow", map[string]any{"yaml": yaml})
		require.Empty(t, msg)
		raced(t, admin, kube, auto)
	})
	t.Run("approval without the policy", func(t *testing.T) {
		admin, kube := cluster(t, "authoring.policy.enabled=false")
		approvals := &starts{}
		approvedLive(t, admin, kube, approvals, serve(t, kube, approvals, nil), "raced-same", yaml)
		raced(t, admin, kube, nil)
	})
}

// The same agent creates the watch after A reads a free name and before A's dry run.
func TestAWatchTheSameAgentCreatesBetweenTheReadAndTheDryRunTakesTheLaterSpec(t *testing.T) {
	admin, kube := cluster(t, "authoring.autoApprove=true")
	auto := &authoring.AutoApprove{MaxTriggers: 2, MinInterval: time.Nanosecond}
	yaml := strings.ReplaceAll(watch, "jira-dashboard-watch", "raced-self")
	raced := &racer{Client: kube, kind: "Workflow", gets: map[int]func(){1: func() {
		_, msg := call(t, serve(t, kube, &starts{}, auto), "applyWorkflow", map[string]any{"yaml": strings.Replace(yaml, "report the changes.", "report the changes to #platform.", 1)})
		assert.Empty(t, msg)
	}}}

	r, msg := call(t, serve(t, raced, &starts{}, auto), "applyWorkflow", map[string]any{"yaml": yaml})

	require.Empty(t, msg)
	require.Equal(t, authoring.StateLive, r.State)
	var wf v1alpha1.Workflow
	require.NoError(t, admin.Get(t.Context(), client.ObjectKey{Namespace: testNS, Name: "raced-self"}, &wf))
	spec, err := json.Marshal(wf.Spec)
	require.NoError(t, err)
	require.Contains(t, string(spec), "report the changes.")
	require.NotContains(t, string(spec), "#platform")
}

func serveAs(t *testing.T, kube client.Client, approvals authoring.Approvals, auto *authoring.AutoApprove, agent string) *mcp.ClientSession {
	t.Helper()
	srv := authoring.NewDirect(kube, approvals, testNS, ir.Policy{Users: []string{"alice"}, Deadline: time.Hour}, auto, toolHosts, 0, slog.Default())
	web := httptest.NewServer(srv.Handler(authoring.Tokens{agent + "-token": agent}.Verify))
	t.Cleanup(web.Close)
	return connect(t, web.URL, agent+"-token")
}

// labelOf returns the authored-by label of obj under name, or "" when there is no such object.
func labelOf(t *testing.T, admin client.Client, name string, obj client.Object) string {
	t.Helper()
	err := admin.Get(t.Context(), client.ObjectKey{Namespace: testNS, Name: name}, obj)
	require.NoError(t, client.IgnoreNotFound(err))
	return obj.GetLabels()[authoring.AuthoredBy]
}

// Agent A's apply writes its Workflow, A's own delete removes it, and agent B's apply
// writes B's Workflow before A's apply writes the trigger.
func TestAWatchSplitBetweenTwoAgentsCannotHappen(t *testing.T) {
	for _, mode := range []struct {
		name   string
		values []string
		auto   *authoring.AutoApprove
	}{
		{"approval with the policy", nil, nil},
		{"approval without the policy", []string{"authoring.policy.enabled=false"}, nil},
		{"auto-approve with the policy", []string{"authoring.autoApprove=true"}, &authoring.AutoApprove{MaxTriggers: 2, MinInterval: time.Minute}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			admin, kube := cluster(t, mode.values...)
			yaml := strings.ReplaceAll(watch, "jira-dashboard-watch", "adv-cross")
			bParked, aTrigDone := make(chan struct{}), make(chan struct{})
			bResult := make(chan string, 1)

			deleterA := serveAs(t, kube, &starts{}, mode.auto, "assistant")
			racerB := &racer{Client: kube, kind: "Workflow", patches: map[int]func(){1: func() {
				close(bParked)
				<-aTrigDone
			}}}
			sessionB := serveAs(t, racerB, &starts{}, mode.auto, "agent-b")

			innerA := &racer{Client: kube, kind: "Workflow", patches: map[int]func(){1: func() {
				_, msg := call(t, deleterA, "deleteWorkflow", map[string]any{"name": "adv-cross"})
				assert.Empty(t, msg, "A's own delete")
				go func() {
					res, err := sessionB.CallTool(context.Background(), &mcp.CallToolParams{Name: "applyWorkflow", Arguments: map[string]any{"yaml": yaml}})
					if err != nil {
						bResult <- "transport: " + err.Error()
						return
					}
					if res.IsError {
						bResult <- res.Content[0].(*mcp.TextContent).Text
						return
					}
					bResult <- ""
				}()
				<-bParked
			}}}
			racerA := &racer{Client: innerA, kind: "WorkflowTrigger", writes: map[int]func(){1: func() { close(aTrigDone) }}}
			sessionA := serveAs(t, racerA, &starts{}, mode.auto, "assistant")

			rA, msgA := call(t, sessionA, "applyWorkflow", map[string]any{"yaml": yaml})
			t.Logf("A's receipt: %+v, error: %q", rA, msgA)
			msgB := <-bResult
			t.Logf("B's error: %q", msgB)

			wfLabel, trigLabel := labelOf(t, admin, "adv-cross", &v1alpha1.Workflow{}), labelOf(t, admin, "adv-cross", &v1alpha1.WorkflowTrigger{})
			t.Logf("end state: Workflow authored-by=%q, WorkflowTrigger authored-by=%q", wfLabel, trigLabel)
			if wfLabel != "" && trigLabel != "" {
				require.Equal(t, wfLabel, trigLabel, "one agent's trigger points at the other agent's Workflow")
			}
			_, delA := call(t, deleterA, "deleteWorkflow", map[string]any{"name": "adv-cross"})
			_, delB := call(t, sessionB, "deleteWorkflow", map[string]any{"name": "adv-cross"})
			t.Logf("afterwards A's delete: %q; B's delete: %q", delA, delB)
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				for _, obj := range []client.Object{&v1alpha1.Workflow{}, &v1alpha1.WorkflowTrigger{}} {
					err := admin.Get(t.Context(), client.ObjectKey{Namespace: testNS, Name: "adv-cross"}, obj)
					assert.True(c, apierrors.IsNotFound(err), "the agents' deletes leave %T behind: %v", obj, err)
				}
			}, 10*time.Second, 100*time.Millisecond)
		})
	}
}

// workflowDeleteHook runs before once, before the first delete of a Workflow. An error from
// before is returned instead of the delete.
type workflowDeleteHook struct {
	client.Client
	before func() error
}

func (h *workflowDeleteHook) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if _, ok := obj.(*v1alpha1.Workflow); ok && h.before != nil {
		before := h.before
		h.before = nil
		if err := before(); err != nil {
			return err
		}
	}
	return h.Client.Delete(ctx, obj, opts...)
}

func TestAFailedApplyKeepsAWorkflowAPersonTookOver(t *testing.T) {
	admin, kube := cluster(t)
	for name, change := range map[string]func(*v1alpha1.Workflow){
		"spec":              func(wf *v1alpha1.Workflow) { wf.Spec.Steps[0].Name = "alicesStep" },
		"label-removed":     func(wf *v1alpha1.Workflow) { delete(wf.Labels, authoring.AuthoredBy) },
		"label-changed":     func(wf *v1alpha1.Workflow) { wf.Labels[authoring.AuthoredBy] = "agent-c" },
		"annotation-gitops": func(wf *v1alpha1.Workflow) { wf.Annotations["example.com/managed-by"] = "gitops" },
	} {
		t.Run(name, func(t *testing.T) {
			key := client.ObjectKey{Namespace: testNS, Name: "taken-" + name}
			// The hand-over's patch is the apply's last write to the Workflow.
			agent := serveAs(t, &racer{Client: kube, kind: "Workflow", patches: map[int]func(){1: func() {
				var wf v1alpha1.Workflow
				assert.NoError(t, admin.Get(context.Background(), key, &wf))
				orig := wf.DeepCopy()
				change(&wf)
				assert.NoError(t, admin.Patch(context.Background(), &wf, client.MergeFrom(orig)))
				_, trig := authored(t, key.Name, nil)
				trig.Labels = nil
				assert.NoError(t, admin.Create(context.Background(), trig))
			}}}, &starts{}, nil, "agent-b")
			_, msg := call(t, agent, "applyWorkflow", map[string]any{"yaml": strings.ReplaceAll(watch, "jira-dashboard-watch", key.Name)})
			require.Contains(t, msg, authoring.ErrNotYours.Error())
			require.NoError(t, admin.Get(t.Context(), key, &v1alpha1.Workflow{}), "the failed apply deleted the person's Workflow")
		})
	}
}

func TestAFailedApplyTakesBackItsWorkflow(t *testing.T) {
	admin, kube := cluster(t)
	othersTrigger := func(t *testing.T, name string) func() {
		return func() {
			_, trig := authored(t, name, nil)
			trig.Labels[authoring.AuthoredBy] = "agent-a"
			assert.NoError(t, admin.Create(context.Background(), trig))
		}
	}
	apply := func(t *testing.T, name string, kube client.Client, approvals authoring.Approvals) string {
		_, msg := call(t, serveAs(t, kube, approvals, nil, "agent-b"), "applyWorkflow", map[string]any{"yaml": strings.ReplaceAll(watch, "jira-dashboard-watch", name)})
		return msg
	}
	exists := func(t *testing.T, name string) bool {
		err := admin.Get(t.Context(), client.ObjectKey{Namespace: testNS, Name: name}, &v1alpha1.Workflow{})
		require.NoError(t, client.IgnoreNotFound(err))
		return err == nil
	}

	t.Run("after a Temporal error", func(t *testing.T) {
		require.Contains(t, apply(t, "temporal-down", kube, &terminateFails{starts: &starts{}, fail: true}), "connection refused")
		require.False(t, exists(t, "temporal-down"))
	})

	t.Run("when the hand-over after the create fails", func(t *testing.T) {
		require.Contains(t, apply(t, "handover-fails", patchFails{Client: kube, kind: "Workflow"}, &starts{}), "worker lost")
		require.False(t, exists(t, "handover-fails"))
	})

	t.Run("when its trigger was deleted meanwhile", func(t *testing.T) {
		const name = "trigger-gone"
		require.Empty(t, apply(t, name, kube, &starts{}))
		wf, trig := authored(t, name, nil)
		require.NoError(t, admin.Delete(t.Context(), wf))
		require.NotEmpty(t, apply(t, name, &racer{Client: kube, kind: "Workflow", patches: map[int]func(){1: func() {
			assert.NoError(t, admin.Delete(context.Background(), trig))
		}}}, &starts{}))
		require.False(t, exists(t, name))
	})

	t.Run("when a status write lands before the delete", func(t *testing.T) {
		const name = "status-bump"
		hook := &workflowDeleteHook{Client: kube, before: func() error {
			var wf v1alpha1.Workflow
			assert.NoError(t, admin.Get(context.Background(), client.ObjectKey{Namespace: testNS, Name: name}, &wf))
			wf.Status.LatestRevision = "sha256:abc"
			return admin.Status().Update(context.Background(), &wf)
		}}
		msg := apply(t, name, &racer{Client: hook, kind: "Workflow", patches: map[int]func(){1: othersTrigger(t, name)}}, &starts{})
		require.Contains(t, msg, authoring.ErrNotYours.Error())
		require.False(t, exists(t, name))
	})

	t.Run("and says so when it can't", func(t *testing.T) {
		const name = "delete-fails"
		hook := &workflowDeleteHook{Client: kube, before: func() error { return errors.New("the API server went away") }}
		msg := apply(t, name, &racer{Client: hook, kind: "Workflow", patches: map[int]func(){1: othersTrigger(t, name)}}, &starts{})
		require.Contains(t, msg, authoring.ErrNotYours.Error())
		require.Contains(t, msg, "ask a person to delete the Workflow")
		require.True(t, exists(t, name))
	})

	t.Run("and says how to tell when the delete's answer is lost", func(t *testing.T) {
		const name = "answer-lost"
		hook := &workflowDeleteHook{Client: kube, before: func() error {
			wf, _ := authored(t, name, nil)
			return errors.Join(admin.Delete(context.Background(), wf), errors.New("timeout"))
		}}
		msg := apply(t, name, hook, &terminateFails{starts: &starts{}, fail: true})
		require.Contains(t, msg, `nothing named "answer-lost" is yours, there is nothing left to do`)
		_, msg = call(t, serveAs(t, kube, &starts{}, nil, "agent-b"), "deleteWorkflow", map[string]any{"name": name})
		require.Equal(t, `nothing named "answer-lost" is yours`, msg)
	})

	t.Run("but not from the agent's other apply on another replica", func(t *testing.T) {
		const name = "two-applies"
		require.Contains(t, apply(t, name, &racer{Client: kube, kind: "Workflow", patches: map[int]func(){1: func() {
			assert.Empty(t, apply(t, name, kube, &starts{}))
		}}}, &terminateFails{starts: &starts{}, fail: true}), "connection refused")
		require.True(t, exists(t, name), "the accepted apply lost its Workflow")
	})
}

// slowTerminate runs terminates[n] in place of the n-th TerminateWorkflow.
type slowTerminate struct {
	*starts
	calls      atomic.Int32
	terminates map[int32]func(context.Context) error
}

func (s *slowTerminate) TerminateWorkflow(ctx context.Context, id, run, reason string, details ...any) error {
	if f := s.terminates[s.calls.Add(1)]; f != nil {
		return f(ctx)
	}
	return s.starts.TerminateWorkflow(ctx, id, run, reason, details...)
}

// Temporal is slow, so the agent sends the apply again while the first call waits there. Then
// the first call fails.
func TestARetryWhileTemporalIsSlowKeepsItsWorkflow(t *testing.T) {
	admin, kube := cluster(t)
	// retried returns the retry's error, and runs second in the retry's TerminateWorkflow.
	retried := func(t *testing.T, yaml, retry string, second func()) string {
		firstDone, secondIn, answer := make(chan struct{}), make(chan struct{}), make(chan string, 1)
		approvals := &slowTerminate{starts: &starts{}}
		agent := serveAs(t, kube, approvals, nil, "agent-b")
		approvals.terminates = map[int32]func(context.Context) error{
			1: func(ctx context.Context) error {
				deadline, ok := ctx.Deadline()
				assert.True(t, ok && time.Until(deadline) <= 30*time.Second, "the apply holds the lock with no bound")
				go func() {
					res, err := agent.CallTool(context.Background(), &mcp.CallToolParams{Name: "applyWorkflow", Arguments: map[string]any{"yaml": retry}})
					if !assert.NoError(t, err) || !res.IsError {
						answer <- ""
						return
					}
					answer <- res.Content[0].(*mcp.TextContent).Text
				}()
				// Without the lock the retry gets as far as this call does.
				select {
				case <-secondIn:
				case <-time.After(testutil.Scale(2 * time.Second)):
				}
				return errors.New("deadline exceeded")
			},
			2: func(context.Context) error {
				close(secondIn)
				<-firstDone
				second()
				return nil
			},
		}
		_, msg := call(t, agent, "applyWorkflow", map[string]any{"yaml": yaml})
		require.Contains(t, msg, "deadline exceeded")
		close(firstDone)
		return <-answer
	}

	t.Run("the same apply", func(t *testing.T) {
		yaml := strings.ReplaceAll(watch, "jira-dashboard-watch", "retry-same")
		require.Empty(t, retried(t, yaml, yaml, func() {}))
		require.Equal(t, "agent-b", labelOf(t, admin, "retry-same", &v1alpha1.Workflow{}))
		require.Equal(t, "agent-b", labelOf(t, admin, "retry-same", &v1alpha1.WorkflowTrigger{}))
	})
	t.Run("another spec, and another agent's trigger lands first", func(t *testing.T) {
		yaml := strings.ReplaceAll(watch, "jira-dashboard-watch", "retry-other")
		msg := retried(t, yaml, strings.Replace(yaml, "report the changes.", "report the changes to #platform.", 1), func() {
			_, trig := authored(t, "retry-other", nil)
			trig.Labels[authoring.AuthoredBy] = "agent-a"
			assert.NoError(t, admin.Create(context.Background(), trig))
		})
		require.Contains(t, msg, authoring.ErrNotYours.Error())
		require.Empty(t, labelOf(t, admin, "retry-other", &v1alpha1.Workflow{}))
	})
}
