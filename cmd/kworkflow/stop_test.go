package main

import (
	"bytes"
	"context"
	"go/ast"
	"go/constant"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"golang.org/x/tools/go/packages"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// A worker that is told to stop while the agent hasn't answered its call waits for the answer and
// reports it, so the run goes on at the next worker at once. Meanwhile it answers its probes and
// makes no call for a new run, and the next worker does. Temporal can hand the stopping worker a
// workflow task of the new run, which the worker drops. The next worker then gets that task 10
// seconds later, within the time this test waits for its call.
func TestAStoppingWorkerEndsItsCall(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{Namespace: testNamespace})
	fake := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "ok"}}
	})
	t.Cleanup(fake.Close)
	agent, err := url.Parse(fake.URL)
	require.NoError(t, err)
	proxy := httputil.NewSingleHostReverseProxy(agent)
	// opened gets the worker of each call that opens one of this test's runs, and the agent
	// answers such a call only after answer. The workers poll the product's queue, so they can also
	// take a run that another test of this package left, whose calls pass.
	opened, answer := make(chan string, 100), make(chan struct{})
	held := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		if bytes.Contains(body, []byte("Work on stop-")) {
			opened <- r.Header.Get("X-User-Id")
			<-answer
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(held.Close)
	letAnswer := sync.OnceFunc(func() { close(answer) })

	_, keys := inboxkey.Files(t)
	var logs lockedBuffer
	work := func(name, metricsAddr string) (stop context.CancelFunc, stopped chan error) {
		ctx, cancel := context.WithCancel(t.Context())
		stopped, gone := make(chan error, 1), make(chan struct{})
		go func() {
			defer close(gone)
			stopped <- run(ctx, slog.New(slog.NewTextHandler(&logs, nil)), "worker", []string{"--temporal-namespace", testNamespace,
				"--kagent-url", held.URL, "--kagent-user-id", name, "--metrics-addr", metricsAddr, "--response-keys-dir", keys})
		}()
		t.Cleanup(func() {
			letAnswer()
			cancel()
			<-gone
		})
		return cancel, stopped
	}
	start := func() client.WorkflowRun {
		id := "stop-" + uuid.NewString()
		t.Cleanup(func() { terminateTree(tc, id) })
		def := ir.Definition{Version: ir.Version, Namespace: "ns", Name: "wf", Digest: "sha256:test", Steps: []ir.Step{{
			Name: "a", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: 10 * time.Minute,
			Agent: &ir.AgentStep{Agent: "agent", Message: "Work on " + id, Policy: &ir.Policy{Users: []string{"alice"}}},
		}}}
		r, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
		require.NoError(t, err)
		return r
	}
	openedBy := func(worker, what string) {
		t.Helper()
		select {
		case by := <-opened:
			require.Equal(t, worker, by, what)
		case <-time.After(testutil.Scale(30 * time.Second)):
			t.Fatalf("no call to the agent for %s", what)
		}
	}

	metricsAddr := freeAddr(t)
	stop, stopped := work("old", metricsAddr)
	first := start()
	openedBy("old", "the first run")
	stop()
	// The worker logs this right before it stops taking tasks. A call that it lost would come again only after engine.LongestActivity.
	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "stopping: ") }, testutil.Scale(30*time.Second), time.Millisecond)
	second := start()
	// Nothing says that a worker took no run, so give it the time in which it takes one.
	select {
	case err := <-stopped:
		t.Fatalf("the worker stopped while the agent had not answered its call: %v", err)
	case <-time.After(2 * time.Second):
	}
	require.Empty(t, opened, "the stopping worker called the agent for a run that started after it was told to stop")
	resp, err := http.Get("http://" + metricsAddr + "/healthz")
	require.NoError(t, err, "the stopping worker's /healthz")
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusOK, resp.StatusCode)

	work("new", "127.0.0.1:0")
	openedBy("new", "the second run, while the old worker still waits")
	select {
	case err := <-stopped:
		t.Fatalf("the worker stopped while the agent had not answered its call: %v", err)
	default:
	}

	letAnswer()
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(testutil.Scale(30 * time.Second)):
		t.Fatal("the worker didn't stop once the agent had answered")
	}
	step, err := tc.DescribeWorkflow(t.Context(), first.GetID()+"/s/a/a1", "")
	require.NoError(t, err)
	for _, a := range step.RawResponse.PendingActivities {
		require.NotEqual(t, "SendOpening", a.ActivityType.Name, "the worker stopped and didn't report its call")
	}
	soon, cancel := context.WithTimeout(t.Context(), testutil.Scale(time.Minute))
	defer cancel()
	require.NoError(t, first.Get(soon, nil), "the first run, whose call the stopping worker had out")
	require.NoError(t, second.Get(soon, nil))
}

// Kubernetes kills a pod once its grace period is over, so the worker's is longer than the time
// that a stopping worker waits.
func TestTheWorkersPodOutlivesItsStop(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	const afterStop = 15 * time.Second
	for name, kind := range map[string]string{"worker.versioning.enabled=false": "Deployment", "worker.versioning.enabled=true": "WorkerDeployment"} {
		t.Run(kind, func(t *testing.T) {
			out, err := exec.Command("helm", "template", "kw", filepath.Join("..", "..", "charts", "kworkflow"),
				"--set", "responseSigning.publicKeys={k}", "--set", name).Output()
			require.NoError(t, err)
			var pod *corev1.PodSpec
			for doc := range strings.SplitSeq(string(out), "\n---\n") {
				var o struct {
					Kind     string
					Metadata struct{ Name string }
					Spec     struct {
						appsv1.DeploymentSpec `json:",inline"`
						Deployment            appsv1.DeploymentSpec
					}
				}
				require.NoError(t, yaml.Unmarshal([]byte(doc), &o))
				if o.Kind != kind || o.Metadata.Name != "kw-worker" {
					continue
				}
				pod = &o.Spec.Template.Spec
				if kind == "WorkerDeployment" {
					pod = &o.Spec.Deployment.Template.Spec
				}
			}
			require.NotNil(t, pod, "the chart rendered no %s kw-worker", kind)
			require.NotNil(t, pod.TerminationGracePeriodSeconds)
			grace := time.Duration(*pod.TerminationGracePeriodSeconds) * time.Second
			require.GreaterOrEqual(t, grace, engine.WorkerStopTimeout+afterStop,
				"terminationGracePeriodSeconds in charts/kworkflow/templates/worker.yaml must leave %s after engine.WorkerStopTimeout", afterStop)
		})
	}
}

// A stopping worker waits engine.WorkerStopTimeout for its activities, so none may run longer than
// engine.LongestActivity, and each says how long it runs with a constant that this test can read.
// A local activity runs within a workflow task, and its options aren't read here.
func TestNoActivityOutlastsAStoppingWorker(t *testing.T) {
	pkgs, err := packages.Load(&packages.Config{Mode: packages.NeedName | packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo, Dir: filepath.Join("..", "..")},
		"./internal/...", "./cmd/...")
	require.NoError(t, err)
	limit := int64(engine.LongestActivity)
	options := 0
	for _, pkg := range pkgs {
		require.Empty(t, pkg.Errors)
		at := func(n ast.Node) string { return pkg.Fset.Position(n.Pos()).String() }
		check := func(e ast.Expr) {
			v := pkg.TypesInfo.Types[e].Value
			if v == nil {
				t.Errorf("%s: StartToCloseTimeout is no constant, so nothing compares it with engine.LongestActivity", at(e))
				return
			}
			if d, _ := constant.Int64Val(v); d > limit {
				t.Errorf("%s: StartToCloseTimeout is %s, over engine.LongestActivity (%s): raise that constant, and with it the worker's terminationGracePeriodSeconds",
					at(e), time.Duration(d), engine.LongestActivity)
			}
		}
		for _, file := range pkg.Syntax {
			ast.Inspect(file, func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.CompositeLit:
					if typ := pkg.TypesInfo.TypeOf(n); typ == nil || typ.String() != "go.temporal.io/sdk/workflow.ActivityOptions" {
						return true
					}
					options++
					set := false
					for _, field := range n.Elts {
						if kv, ok := field.(*ast.KeyValueExpr); ok && kv.Key.(*ast.Ident).Name == "StartToCloseTimeout" {
							set = true
							check(kv.Value)
						}
					}
					if !set {
						t.Errorf("%s: these options set no StartToCloseTimeout", at(n))
					}
				case *ast.AssignStmt:
					for i, left := range n.Lhs {
						sel, ok := left.(*ast.SelectorExpr)
						if ok && sel.Sel.Name == "StartToCloseTimeout" && pkg.TypesInfo.TypeOf(sel.X).String() == "go.temporal.io/sdk/workflow.ActivityOptions" && len(n.Rhs) == len(n.Lhs) {
							check(n.Rhs[i])
						}
					}
				}
				return true
			})
		}
	}
	require.Greater(t, options, 20, "the test found too few activity options to be reading the code")
}
