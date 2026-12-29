//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/gateway"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// TestRunsSurviveTheDeathOfAServerAndAWorker runs as many servers, workers and controllers as
// the chart does by default, and kills one of each with SIGKILL while there is work:
//
//   - The worker dies after the agent took its message and before the worker has the answer. The
//     run finishes. The agent gets this message twice, because the next worker can't know that it
//     arrived. The message ID is the same, so the agent works on it once. The agent gets every
//     other message once.
//   - The server dies while signed deliveries arrive, after it took one and before the sender has
//     the answer. The test sends a delivery without a 2xx again, as GitHub's redelivery script
//     does. Each delivery starts one run.
//   - Alice answers an approval that opened before both deaths, and its run finishes.
//   - The controller that leads dies, and another one compiles a changed Workflow.
//
// The test takes over 3 minutes, because Temporal repeats the dead worker's call only after
// engine.LongestActivity. It runs in a Temporal namespace of its own.
func TestRunsSurviveTheDeathOfAServerAndAWorker(t *testing.T) {
	soon := testutil.Scale(time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), engine.LongestActivity+5*soon)
	defer cancel()
	kube, kubeconfig := testCluster(t)
	ns, tc := temporalNamespace(t, "kw-e2e-survival-")

	// The pull requests, one run each. The rest up to last arrive while the server dies.
	const waitsForAlice, losesItsWorker, losesItsServer, last = 1, 2, 12, 22
	const name = "github"
	object := metav1.ObjectMeta{Namespace: testNS, Name: name}
	wf := &v1alpha1.Workflow{ObjectMeta: object, Spec: v1alpha1.WorkflowSpec{
		HumanPolicies: map[string]v1alpha1.HumanPolicy{"reviewers": {Users: []string{"alice"}}},
		Steps: []v1alpha1.Step{
			{Name: "review", Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "reviewer"}, Message: "Review pull request ${{ input.pr }}."}},
			{Name: "merge", If: fmt.Sprintf("input.pr == '%d'", waitsForAlice), Approval: &v1alpha1.ApprovalStep{Policy: "reviewers", Title: "Merge?"}},
		},
	}}
	apply(t, ctx, kube,
		&corev1.Namespace{Name: testNS},
		&corev1.Secret{ObjectMeta: sharedWith(object, name), StringData: map[string]string{"current": webhookKey}},
		&v1alpha1.EventSource{ObjectMeta: object, Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{
			Profile: v1alpha1.ProfileGitHub, SecretRef: &v1alpha1.SecretRef{Name: name, Keys: []string{"current"}},
		}}},
		wf,
		&v1alpha1.WorkflowTrigger{ObjectMeta: object, Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: name},
			Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: name}}},
			Input:       map[string]string{"pr": "${{ string(event.data.number) }}"},
		}},
	)

	fake := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "reviewed"}}
	})
	t.Cleanup(fake.Close)
	var mu sync.Mutex
	messages := map[string]int{}
	agentTook := make(chan struct{})
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		var pr string
		if m := reviewed.FindSubmatch(body); m != nil {
			pr = string(m[1])
		}
		mu.Lock()
		messages[pr]++
		hold := pr == fmt.Sprint(losesItsWorker) && messages[pr] == 1
		mu.Unlock()
		answerThrough(fake.URL, func(*http.Response) error {
			if !hold {
				return nil
			}
			close(agentTook)
			<-r.Context().Done()
			return errors.New("the worker is gone")
		}).ServeHTTP(w, r)
	}))
	t.Cleanup(agent.Close)

	bin := buildBinary(t, t.TempDir())
	tokens := filepath.Join(t.TempDir(), "tokens.json")
	if err := os.WriteFile(tokens, []byte(`{"`+aliceToken+`": {"user": "alice"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	values, err := os.ReadFile("../../charts/kworkflow/values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	type part struct{ Replicas int }
	var chart struct{ Server, Worker, Controller part }
	if err := yaml.Unmarshal(values, &chart); err != nil {
		t.Fatal(err)
	}
	start := func(name string, of part, args ...string) []*process {
		var ps []*process
		for i := range of.Replicas {
			p := &process{
				t: t, bin: bin, name: name, args: args, log: filepath.Join(t.ArtifactDir(), fmt.Sprintf("survival-%s-%d.log", name, i)),
				env: []string{"TEMPORAL_NAMESPACE=" + ns, "KUBECONFIG=" + kubeconfig},
			}
			p.start()
			t.Cleanup(p.crash)
			ps = append(ps, p)
		}
		for _, p := range ps {
			p.addr("metrics")
		}
		return ps
	}
	workers := start("worker", chart.Worker, "--kagent-url", agent.URL)
	servers := start("server", chart.Server, "--inbox-tokens", tokens)
	controllers := start("controller", chart.Controller, "--leader-election-namespace", testNS)

	// service sends each request to the next server, as the chart's Service does. It keeps a
	// dead server in turn, as a Service does until Kubernetes notices.
	var turn atomic.Int64
	var serverDied atomic.Bool
	survivor := make(chan int, 1)
	var fronts []http.Handler
	for i, s := range servers {
		fronts = append(fronts, answerThrough("http://"+s.addr("http"), func(resp *http.Response) error {
			if resp.Request.Header.Get("X-GitHub-Delivery") != fmt.Sprint(losesItsServer) || resp.StatusCode/100 != 2 || !serverDied.CompareAndSwap(false, true) {
				return nil
			}
			s.crash()
			survivor <- (i + 1) % len(servers)
			return errors.New("the server is gone")
		}))
	}
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fronts[int(turn.Add(1))%len(fronts)].ServeHTTP(w, r)
	}))
	t.Cleanup(service.Close)
	// deliver sends pull request n's delivery until a server answers 2xx.
	deliver := func(n int) (gateway.Result, error) {
		body := fmt.Sprintf(`{"action":"opened","number":%d,"pull_request":{},"sender":{"login":"bob"}}`, n)
		for deadline := time.After(soon); ; {
			var res gateway.Result
			resp, err := (&http.Client{Timeout: soon}).Do(signedWebhook(t, service.URL+"/hooks/"+testNS+"/"+name, fmt.Sprint(n), body))
			if err == nil {
				err = json.NewDecoder(resp.Body).Decode(&res)
				_ = resp.Body.Close()
				if err == nil && resp.StatusCode/100 == 2 {
					return res, nil
				}
				err = fmt.Errorf("status %d, %v", resp.StatusCode, err)
			}
			select {
			case <-deadline:
				return res, fmt.Errorf("no server took delivery %d: %w", n, err)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	started := func(n int) string {
		t.Helper()
		res, err := deliver(n)
		if err != nil || len(res.Targets) != 1 {
			t.Fatalf("delivery %d: %+v, %v, want one run", n, res, err)
		}
		return res.Targets[0]
	}

	approved := started(waitsForAlice)
	approval := inboxClient{t, "http://" + servers[0].addr("http"), aliceToken}.WaitFor(engine.KindApproval, name)

	interrupted := started(losesItsWorker)
	select {
	case <-agentTook:
	case <-time.After(soon):
		t.Fatal("no worker called the agent")
	}
	var caller *process
	waitFor(t, soon, "Temporal to name the worker that called the agent", func() bool {
		step, err := tc.DescribeWorkflow(ctx, interrupted+"/s/review/a1", "")
		if err != nil {
			return false
		}
		for _, a := range step.RawResponse.PendingActivities {
			for _, w := range workers {
				if strings.HasPrefix(a.LastWorkerIdentity, fmt.Sprint(w.cmd.Process.Pid, "@")) {
					caller = w
				}
			}
		}
		return caller != nil
	})
	caller.crash()
	workerDied := time.Now()

	var senders sync.WaitGroup
	numbers := make(chan int)
	for range 4 {
		senders.Go(func() {
			for n := range numbers {
				res, err := deliver(n)
				if err != nil {
					t.Error(err)
				} else if n == losesItsServer && res.Outcome != gateway.OutcomeDuplicate {
					t.Errorf("the delivery whose answer was lost, sent again: %+v, want duplicate", res)
				}
			}
		})
	}
	for n := losesItsWorker + 1; n <= last; n++ {
		numbers <- n
	}
	close(numbers)
	senders.Wait()
	if t.Failed() {
		t.FailNow()
	}

	alice := inboxClient{t, "http://" + servers[<-survivor].addr("http"), aliceToken}
	waitFor(t, soon, "an answer to alice's approval", func() bool {
		status, body := alice.Respond(approval.ID, map[string]any{"approved": true})
		if status != http.StatusOK && status != http.StatusServiceUnavailable {
			t.Fatalf("alice approves after the deaths: %d %s", status, body)
		}
		return status == http.StatusOK
	})
	waitFor(t, soon, "the approved run to finish", func() bool {
		d, err := tc.DescribeWorkflow(ctx, approved, "")
		return err == nil && d.Status == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	})

	compiled := func() bool {
		if err := kube.Get(ctx, ctrlclient.ObjectKeyFromObject(wf), wf); err != nil {
			t.Fatal(err)
		}
		c := meta.FindStatusCondition(wf.Status.Conditions, "Compiled")
		return c != nil && c.Status == metav1.ConditionTrue && c.ObservedGeneration == wf.Generation
	}
	waitFor(t, soon, "a controller to compile the Workflow", compiled)
	var leader *process
	waitFor(t, soon, "a controller to say that it leads", func() bool {
		for _, c := range controllers {
			if metric(t, c.addr("metrics"), "leader_election_master_status", nil) == 1 {
				leader = c
			}
		}
		return leader != nil
	})
	leader.crash()
	wf.Spec.Steps[1].Approval.Title = "Merge it?"
	if err := kube.Update(ctx, wf); err != nil {
		t.Fatal(err)
	}
	// The dead leader's Lease runs out after 15 seconds.
	waitFor(t, soon, "another controller to compile the changed Workflow", compiled)

	var runs map[string]int
	waitFor(t, time.Until(workerDied.Add(engine.LongestActivity+soon)), "every run to finish", func() bool {
		list, err := tc.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Namespace: ns})
		if err != nil {
			return false
		}
		runs = map[string]int{}
		for _, e := range list.Executions {
			if e.Status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
				return false
			}
			if e.Status != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
				t.Fatalf("%s ended %s", e.Execution.WorkflowId, e.Status)
			}
			if e.Type.Name == engine.RunWorkflowName {
				runs[fmt.Sprint(runInput(t, ctx, tc, e.Execution.WorkflowId).Input["pr"])]++
			}
		}
		return len(runs) == last
	})
	t.Logf("the last run finished %s after its worker died", time.Since(workerDied).Round(time.Second))

	worked := map[string]int{}
	for _, open := range fake.Opens() {
		worked[string(reviewed.FindSubmatch(fmt.Append(nil, open["parts"]))[1])]++
	}
	mu.Lock()
	defer mu.Unlock()
	for n := 1; n <= last; n++ {
		pr, sent := fmt.Sprint(n), 1
		if n == losesItsWorker {
			sent = 2
		}
		if runs[pr] != 1 || worked[pr] != 1 || messages[pr] != sent {
			t.Errorf("pull request %s: %d runs, the agent got %d messages and worked %d times; want 1, %d and 1", pr, runs[pr], messages[pr], worked[pr], sent)
		}
	}
}

var reviewed = regexp.MustCompile(`Review pull request (\d+)\.`)

// answerThrough forwards each request to backend. It closes the caller's connection without an
// answer when backend gives none, or when answered returns an error.
func answerThrough(backend string, answered func(*http.Response) error) http.Handler {
	u, err := url.Parse(backend)
	if err != nil {
		panic(err)
	}
	return &httputil.ReverseProxy{
		Rewrite:        func(r *httputil.ProxyRequest) { r.SetURL(u) },
		ModifyResponse: answered,
		ErrorHandler:   func(http.ResponseWriter, *http.Request, error) { panic(http.ErrAbortHandler) },
	}
}
