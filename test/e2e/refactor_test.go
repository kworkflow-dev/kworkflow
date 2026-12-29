//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// TestRefactorInWavesThroughTheBinaries applies examples/refactor unchanged and runs two waves
// through the server and worker binaries. Alice starts the refactor, bob approves each merge,
// the coder fails on one repository, and alice starts the second wave and reads which repository
// it left open.
func TestRefactorInWavesThroughTheBinaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	kube, kubeconfig := testCluster(t)
	ns, tc := temporalNamespace(t, "kw-e2e-refactor-")

	objects := []ctrlclient.Object{&corev1.Namespace{Name: testNS}}
	for _, name := range []string{"refactor", "refactor-wave", "change-repo"} {
		src, err := os.ReadFile("../../examples/refactor/" + name + ".yaml")
		if err != nil {
			t.Fatal(err)
		}
		wf := &v1alpha1.Workflow{}
		if err := yaml.UnmarshalStrict(src, wf); err != nil {
			t.Fatal(err)
		}
		objects = append(objects, wf)
	}
	apply(t, ctx, kube, objects...)

	fake := fakea2a.New(nil)
	t.Cleanup(fake.Close)
	fake.PlanText = func(text string) []fakea2a.Stage {
		var issue int
		var repo string
		if _, err := fmt.Sscanf(text, "Make the change that issue %d in %s asks for.", &issue, &repo); err != nil || repo == "acme/billing" {
			return []fakea2a.Stage{{State: string(kagent.StateFailed)}}
		}
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: fmt.Sprintf(`{"pr": "https://github.com/%s/pull/%d"}`, repo, issue)}}
	}

	dir := t.TempDir()
	tokensFile := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensFile, []byte(`{"`+aliceToken+`": {"user": "alice"}, "`+bobToken+`": {"user": "bob"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	env := []string{"TEMPORAL_NAMESPACE=" + ns, "KUBECONFIG=" + kubeconfig}
	worker, server := startPair(t, buildBinary(t, dir), "refactor",
		procSpec{env, []string{"--kagent-url", fake.URL, "--namespace", testNS}},
		procSpec{env, []string{"--inbox-tokens", tokensFile}})
	metrics := worker.addr("metrics")
	base := "http://" + server.addr("http")
	alice, bob := inboxClient{t, base, aliceToken}, inboxClient{t, base, bobToken}

	if status, body := alice.Start(testNS, "refactor-wave", map[string]any{"units": []any{}}, ""); status != http.StatusForbidden {
		t.Errorf("alice starts a wave herself: %d %s, want 403", status, body)
	}
	unit := func(repo string, issue int) map[string]any { return map[string]any{"repo": repo, "issue": issue} }
	status, root := alice.Start(testNS, "refactor", map[string]any{"waves": []any{
		[]any{unit("acme/protos", 12)}, []any{unit("acme/orders", 41), unit("acme/billing", 7)},
	}}, "")
	if status != http.StatusCreated {
		t.Fatalf("alice starts the refactor: %d %s", status, root)
	}
	t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), root, "", "test over") })

	approve := func(who inboxClient, title string) inbox.TaskItem {
		t.Helper()
		var task inbox.TaskItem
		waitFor(t, time.Minute, "the task "+title, func() bool {
			tasks := who.Tasks()
			i := slices.IndexFunc(tasks, func(task inbox.TaskItem) bool { return task.Title == title })
			if i >= 0 {
				task = tasks[i]
			}
			return i >= 0
		})
		if status, body := who.Respond(task.ID, map[string]any{"approved": true}); status != http.StatusOK {
			t.Fatalf("respond to %s: %d %s", title, status, body)
		}
		return task
	}
	merge := func(repo string, issue int) string {
		t.Helper()
		title := fmt.Sprintf("Merge https://github.com/%s/pull/%d in %s?", repo, issue, repo)
		waitFor(t, time.Minute, title, func() bool {
			return slices.ContainsFunc(bob.Tasks(), func(task inbox.TaskItem) bool { return task.Title == title })
		})
		for _, task := range alice.Tasks() {
			if task.Title == title {
				t.Errorf("alice, who started the refactor, is asked %q", title)
			}
		}
		run, _, _ := strings.Cut(approve(bob, title).ID, "/s/")
		return run
	}

	change := merge("acme/protos", 12)
	detail, _ := bob.Run(change)
	wave, _ := bob.Run(detail.Parent)
	if !strings.HasPrefix(detail.Parent, "run/"+testNS+"/refactor-wave/call") || wave.Parent != root {
		t.Errorf("%s has parent %q, whose parent is %q, want a wave of %s", change, detail.Parent, wave.Parent, root)
	}
	if detail.Place != "" || wave.Place != ir.PlaceWhenNeeded || len(wave.Tasks) > 0 || wave.Elsewhere {
		t.Errorf("places %q and %q with the wave's tasks %+v, want only the change to have a thread", detail.Place, wave.Place, wave.Tasks)
	}
	approve(alice, "Wave 1 of 2 left 0 repositories open. Start the next wave?")
	merge("acme/orders", 41)
	approve(alice, "Wave 2 of 2 left 1 repositories open: acme/billing. End the refactor?")

	var res engine.RunResult
	if err := tc.GetWorkflow(ctx, root, "").Get(ctx, &res); err != nil {
		t.Fatal(err)
	}
	if len(res.Calls) != 2 {
		t.Fatalf("the refactor lists the calls %+v, want two waves", res.Calls)
	}
	var last struct {
		Output struct{ Open []map[string]string }
	}
	if err := tc.GetWorkflow(ctx, res.Calls[1].Run, "").Get(ctx, &last); err != nil {
		t.Fatal(err)
	}
	if open := last.Output.Open; len(open) != 1 || open[0]["repo"] != "acme/billing" || open[0]["status"] != "failed" {
		t.Errorf("the second wave left %v, want acme/billing failed", open)
	}
	for status, want := range map[string]float64{"succeeded": 4, "failed": 1} {
		if got := metric(t, metrics, "kw_steps_total", map[string]string{"kind": "workflow", "status": status}); got != want {
			t.Errorf("kw_steps_total counts %v %s calls, want %v", got, status, want)
		}
	}
}
