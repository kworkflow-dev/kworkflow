package v1alpha1_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// The API server enforces these rules whatever the controller does.
func TestCRDValidation(t *testing.T) {
	cfg := testutil.Envtest(t, envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "deploy", "crds")},
		ErrorIfCRDPathMissing: true,
	}).Config
	c, err := client.New(cfg, client.Options{})
	require.NoError(t, err)

	for _, tc := range []struct{ name, manifest, want string }{
		{"steps and stages", `
kind: Workflow
spec:
  steps:
    - name: a
      approval: {policy: p, title: t}
  start: b
  stages:
    b: {approval: {policy: p, title: t}, next: [{to: end}]}
`, "set exactly one of steps or stages"},
		{"neither steps nor stages", `
kind: Workflow
spec:
  output: {x: "z"}
`, "set exactly one of steps or stages"},
		{"stages without start", `
kind: Workflow
spec:
  stages:
    b: {approval: {policy: p, title: t}, next: [{to: end}]}
`, "set start with stages, and only with stages"},
		{"start without stages", `
kind: Workflow
spec:
  start: a
  steps:
    - name: a
      approval: {policy: p, title: t}
`, "set start with stages, and only with stages"},
		{"stage without next", `
kind: Workflow
spec:
  start: b
  stages:
    b: {approval: {policy: p, title: t}}
`, "spec.stages.b.next: Required value"},
		{"stage is both agent and approval", `
kind: Workflow
spec:
  start: b
  stages:
    b:
      agent: {agentRef: {name: a}, message: m}
      approval: {policy: p, title: t}
      next: [{to: end}]
`, "set exactly one of agent, approval, waitEvent, workflow, parallel or forEach"},
		{"stage whose last transition has a when", `
kind: Workflow
spec:
  start: b
  stages:
    b: {approval: {policy: p, title: t}, next: [{when: "true", to: end}]}
`, "the last transition must leave out when"},
		{"stage transition with an empty when", `
kind: Workflow
spec:
  start: b
  stages:
    b: {approval: {policy: p, title: t}, next: [{when: "", to: end}, {to: end}]}
`, "spec.stages.b.next[0].when: Invalid value"},
		{"stage visited too often", `
kind: Workflow
spec:
  start: b
  stages:
    b: {approval: {policy: p, title: t}, maxVisits: 51, next: [{to: end}]}
`, "spec.stages.b.maxVisits: Invalid value"},
		{"unknown place for the conversation", `
kind: Workflow
spec:
  conversation: {place: nowhere}
  steps:
    - name: a
      approval: {policy: p, title: t}
`, `spec.conversation.place: Unsupported value: "nowhere"`},
		{"step is both agent and approval", `
kind: Workflow
spec:
  steps:
    - name: both
      agent: {agentRef: {name: a}, message: m}
      approval: {policy: p, title: t}
`, "set exactly one of agent, approval, waitEvent, workflow, parallel or forEach"},
		{"step is both a waitEvent and a call", `
kind: Workflow
spec:
  steps:
    - name: both
      waitEvent: {sourceRef: {name: s}, correlation: {key: k, value: v}}
      workflow: {workflowRef: {name: child}}
`, "set exactly one of agent, approval, waitEvent, workflow, parallel or forEach"},
		{"forEach body step is both an agent and a call", `
kind: Workflow
spec:
  steps:
    - name: each
      forEach:
        items: "${{ input.prs }}"
        steps: [{name: a, agent: {agentRef: {name: a}, message: m}, workflow: {workflowRef: {name: child}}}]
`, "set exactly one of agent, approval, waitEvent or workflow"},
		{"a document of an approval", `
kind: Workflow
spec:
  start: b
  stages:
    b: {document: {name: Plan, text: x}, approval: {policy: p, title: t}, next: [{to: end}]}
`, "document is only for an agent step"},
		{"a document of an approval step", `
kind: Workflow
spec:
  steps:
    - name: a
      document: {name: Plan, text: x}
      approval: {policy: p, title: t}
`, "document is only for an agent step"},
		{"a document name of two lines", `
kind: Workflow
spec:
  start: b
  stages:
    b: {document: {name: "The\nplan", text: x}, agent: {agentRef: {name: a}, message: m}, next: [{to: end}]}
`, "spec.stages.b.document.name: Invalid value"},
		{"a document name over 40 characters", `
kind: Workflow
spec:
  start: b
  stages:
    b: {document: {name: ` + strings.Repeat("é", 41) + `, text: x}, agent: {agentRef: {name: a}, message: m}, next: [{to: end}]}
`, "spec.stages.b.document.name: Too long: may not be more than 40"},
		{"a document without text", `
kind: Workflow
spec:
  steps:
    - name: a
      document: {name: Plan}
      agent: {agentRef: {name: a}, message: m}
`, "spec.steps[0].document.text: Required value"},
		{"a description of two lines", `
kind: Workflow
spec:
  start: b
  stages:
    b: {description: "Write\nthe fix", approval: {policy: p, title: t}, next: [{to: end}]}
`, "spec.stages.b.description: Invalid value"},
		{"an empty description", `
kind: Workflow
spec:
  start: b
  stages:
    b: {description: "", approval: {policy: p, title: t}, next: [{to: end}]}
`, "spec.stages.b.description: Invalid value"},
		{"a description over 80 characters", `
kind: Workflow
spec:
  steps:
    - name: a
      description: ` + strings.Repeat("é", 81) + `
      approval: {policy: p, title: t}
`, "spec.steps[0].description: Too long: may not be more than 80"},
		{"a result that says nothing", `
kind: Workflow
spec:
  conversation: {result: {}}
  steps: [{name: a, approval: {policy: p, title: t}}]
`, "spec.conversation.result: Invalid value"},
		{"a button of two lines", `
kind: Workflow
spec:
  conversation: {result: {links: [{text: "View\nit", url: "https://example.com"}]}}
  steps: [{name: a, approval: {policy: p, title: t}}]
`, "spec.conversation.result.links[0].text: Invalid value"},
		{"a call names no workflow", `
kind: Workflow
spec:
  steps:
    - name: call
      workflow: {input: {n: "1"}}
`, "spec.steps[0].workflow.workflowRef: Required value"},
		{"a call to another namespace", `
kind: Workflow
spec:
  steps:
    - name: call
      workflow: {workflowRef: {name: team-b/child}}
`, "spec.steps[0].workflow.workflowRef.name: Invalid value"},
		{"a call to a workflow an expression names", `
kind: Workflow
spec:
  steps:
    - name: call
      workflow: {workflowRef: {name: "${{ input.workflow }}"}}
`, "spec.steps[0].workflow.workflowRef.name: Invalid value"},
		{"a failed call goes on with a word the CRD lacks", `
kind: Workflow
spec:
  steps:
    - name: call
      workflow: {workflowRef: {name: child}, onFailure: ignore}
`, `Unsupported value: "ignore"`},
		{"two steps share a name", `
kind: Workflow
spec:
  steps:
    - name: same
      approval: {policy: p, title: t}
    - name: same
      approval: {policy: p, title: u}
`, "Duplicate value"},
		{"agent in another namespace", `
kind: Workflow
spec:
  steps:
    - name: ask
      agent: {agentRef: {name: team-b/reviewer}, message: m}
`, "spec.steps[0].agent.agentRef.name: Invalid value"},
		{"step is both approval and waitEvent", `
kind: Workflow
spec:
  steps:
    - name: both
      approval: {policy: p, title: t}
      waitEvent: {sourceRef: {name: s}, correlation: {key: k, value: v}}
`, "set exactly one of agent, approval, waitEvent, workflow, parallel or forEach"},
		{"step is both an agent and a forEach", `
kind: Workflow
spec:
  steps:
    - name: both
      agent: {agentRef: {name: a}, message: m}
      forEach: {items: "${{ input.prs }}", steps: [{name: a, approval: {policy: p, title: t}}]}
`, "set exactly one of agent, approval, waitEvent, workflow, parallel or forEach"},
		{"forEach inside a parallel", `
kind: Workflow
spec:
  steps:
    - name: fan
      parallel:
        branches:
          - steps: [{name: a, approval: {policy: p, title: t}}]
          - steps:
              - name: nested
                forEach: {items: "${{ input.prs }}", steps: [{name: b, approval: {policy: p, title: t}}]}
`, "set exactly one of agent, approval, waitEvent or workflow"},
		{"forEach body step is both an agent and an approval", `
kind: Workflow
spec:
  steps:
    - name: each
      forEach:
        items: "${{ input.prs }}"
        steps: [{name: a, agent: {agentRef: {name: a}, message: m}, approval: {policy: p, title: t}}]
`, "set exactly one of agent, approval, waitEvent or workflow"},
		{"forEach runs 51 items at once", `
kind: Workflow
spec:
  steps:
    - name: each
      forEach: {items: "${{ input.prs }}", concurrency: 51, steps: [{name: a, approval: {policy: p, title: t}}]}
`, "should be less than or equal to 50"},
		{"parallel has one branch", `
kind: Workflow
spec:
  steps:
    - name: fan
      parallel:
        branches: [{steps: [{name: a, approval: {policy: p, title: t}}]}]
`, "should have at least 2 items"},
		{"forEach fails into waiting", `
kind: Workflow
spec:
  steps:
    - name: each
      forEach: {items: "${{ input.prs }}", onFailure: wait, steps: [{name: a, approval: {policy: p, title: t}}]}
`, `Unsupported value: "wait"`},
		{"wait times out into retry", `
kind: Workflow
spec:
  steps:
    - name: ci
      waitEvent: {sourceRef: {name: s}, correlation: {key: k, value: v}, onTimeout: retry}
`, `Unsupported value: "retry"`},
		{"a webhook takes bodies over 25 MiB", `
kind: EventSource
spec:
  webhook: {profile: github, secretRef: {name: s, keys: [k]}, maxBodyBytes: 26214401}
`, "should be less than or equal to 26214400"},
		{"correlation keeps events longer than a day", `
kind: EventSource
spec:
  direct: {secretRef: {name: s, keys: [k]}}
  correlation: {keys: {commit: "${{ event.subject }}"}, retention: 25h}
`, "retention must be from 0s to 24h"},
		{"correlation keeps events for a negative time", `
kind: EventSource
spec:
  direct: {secretRef: {name: s, keys: [k]}}
  correlation: {keys: {commit: "${{ event.subject }}"}, retention: -1h}
`, "retention must be from 0s to 24h"},
		{"a wait collects for longer than 10 minutes", `
kind: Workflow
spec:
  steps:
    - name: a
      waitEvent: {sourceRef: {name: s}, correlation: {key: c, value: v}, collectFor: 11m}
`, "collectFor must be from 0s to 10m"},
		{"correlation key name holds a slash", `
kind: EventSource
spec:
  direct: {secretRef: {name: s, keys: [k]}}
  correlation: {keys: {"a/b": "${{ event.subject }}"}}
`, "key names must match"},
		{"correlation has no keys", `
kind: EventSource
spec:
  direct: {secretRef: {name: s, keys: [k]}}
  correlation: {keys: {}}
`, "should have at least 1 properties"},
		{"human policy names nobody", `
kind: Workflow
spec:
  humanPolicies:
    p: {}
  steps:
    - name: ok
      approval: {policy: p, title: t}
`, "set users or groups"},
		{"trigger source is both an event source and a schedule", `
kind: WorkflowTrigger
spec:
  workflowRef: {name: w}
  sources:
    - eventSourceRef: {name: s}
      schedule: {cron: "0 0 * * *"}
`, "set exactly one of eventSourceRef or schedule"},
		{"schedule overlap is neither skip nor allow", `
kind: WorkflowTrigger
spec:
  workflowRef: {name: w}
  sources:
    - schedule: {cron: "0 0 * * *", overlap: queue}
`, `Unsupported value: "queue"`},
		{"schedule is both a cron and an at", `
kind: WorkflowTrigger
spec:
  workflowRef: {name: w}
  sources:
    - schedule: {cron: "0 0 * * *", at: "2026-11-19T15:00:00-08:00"}
`, "set exactly one of cron or at"},
		{"schedule is neither a cron nor an at", `
kind: WorkflowTrigger
spec:
  workflowRef: {name: w}
  sources:
    - schedule: {timeZone: UTC}
`, "set exactly one of cron or at"},
		{"concurrency on a trigger with a schedule source", `
kind: WorkflowTrigger
spec:
  workflowRef: {name: w}
  sources:
    - eventSourceRef: {name: s}
    - schedule: {cron: "0 0 * * *"}
  concurrency: {key: "${{ event.subject }}"}
`, "concurrency is not allowed on a trigger with a schedule source"},
		{"concurrency key is over 1024 bytes", `
kind: WorkflowTrigger
spec:
  workflowRef: {name: w}
  sources:
    - eventSourceRef: {name: s}
  concurrency: {key: "` + strings.Repeat("k", 1025) + `"}
`, "spec.concurrency.key"},
		{"concurrency policy is not queue, skip or replace", `
kind: WorkflowTrigger
spec:
  workflowRef: {name: w}
  sources:
    - eventSourceRef: {name: s}
  concurrency: {key: "${{ event.subject }}", policy: cancel}
`, `Unsupported value: "cancel"`},
		{"at has no offset", `
kind: WorkflowTrigger
spec:
  workflowRef: {name: w}
  sources:
    - schedule: {at: "2026-11-19T15:00:00"}
`, "spec.sources[0].schedule.at"},
		{"event source is both direct and nats", `
kind: EventSource
spec:
  direct: {secretRef: {name: s, keys: [k]}}
  nats: {url: "nats://nats:4222", stream: EVENTS, consumer: kw}
`, "set exactly one of webhook, direct, nats or kafka"},
		{"nats source has no stream, which would be core NATS", `
kind: EventSource
spec:
  nats: {url: "nats://nats:4222", consumer: kw}
`, "stream: Required value"},
		{"event source is both nats and kafka", `
kind: EventSource
spec:
  nats: {url: "nats://nats:4222", stream: EVENTS, consumer: kw}
  kafka: {brokers: ["kafka:9092"], topic: events, group: kw}
`, "set exactly one of webhook, direct, nats or kafka"},
		{"kafka source dead-letters to its own topic", `
kind: EventSource
spec:
  kafka: {brokers: ["kafka:9092"], topic: events, group: kw, deadLetterTopic: events}
`, "deadLetterTopic must differ from topic"},
		{"github webhook has no secret to check signatures with", `
kind: EventSource
spec:
  webhook: {profile: github}
`, "the github and genericHMAC profiles need secretRef"},
		{"webhook profile is unknown", `
kind: EventSource
spec:
  webhook: {profile: pagerduty, secretRef: {name: s, keys: [k]}}
`, `Unsupported value: "pagerduty"`},
		{"kafka source has no brokers", `
kind: EventSource
spec:
  kafka: {brokers: [], topic: events, group: kw}
`, "should have at least 1 items"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var u unstructured.Unstructured
			require.NoError(t, yaml.Unmarshal([]byte(tc.manifest), &u.Object))
			u.SetAPIVersion("kworkflow.dev/v1alpha1")
			u.SetNamespace("default")
			u.SetName("invalid")
			err := c.Create(t.Context(), &u, client.DryRunAll)
			require.ErrorContains(t, err, tc.want)
		})
	}

	t.Run("an empty next gives one error", func(t *testing.T) {
		var u unstructured.Unstructured
		require.NoError(t, yaml.Unmarshal([]byte(`
kind: Workflow
spec:
  start: b
  stages:
    b: {approval: {policy: p, title: t}, next: []}
`), &u.Object))
		u.SetAPIVersion("kworkflow.dev/v1alpha1")
		u.SetNamespace("default")
		u.SetName("invalid")
		var status apierrors.APIStatus
		require.ErrorAs(t, c.Create(t.Context(), &u, client.DryRunAll), &status)
		causes := status.Status().Details.Causes
		require.Len(t, causes, 1, "%v", causes)
		require.Contains(t, causes[0].Message, "should have at least 1 items")
	})

	t.Run("a call as a step, a stage, and in a parallel and a forEach", func(t *testing.T) {
		const call = `workflow: {workflowRef: {name: child}, input: {n: "1"}, onFailure: continue}`
		for _, spec := range []string{
			`{allowedStarters: {workflows: [parent]}, steps: [{name: a, ` + call + `}, {name: b, parallel: {branches: [{steps: [{name: c, ` + call + `}]}, {steps: [{name: d, ` + call + `}]}]}}, {name: e, forEach: {items: "${{ [1] }}", steps: [{name: f, ` + call + `}]}}]}`,
			`{start: a, stages: {a: {` + call + `, next: [{to: end}]}}}`,
		} {
			var u unstructured.Unstructured
			require.NoError(t, yaml.Unmarshal([]byte("kind: Workflow\nspec: "+spec), &u.Object))
			u.SetAPIVersion("kworkflow.dev/v1alpha1")
			u.SetNamespace("default")
			u.SetName("calls")
			require.NoError(t, c.Create(t.Context(), &u, client.DryRunAll, client.FieldValidation("Strict")))
		}
	})

	t.Run("a caller's name that no Workflow can have", func(t *testing.T) {
		for _, name := range []string{"Refactor", "a/b", "${{ input.w }}", ""} {
			wf := &v1alpha1.Workflow{Namespace: "default", Name: "called", Spec: v1alpha1.WorkflowSpec{
				AllowedStarters: &v1alpha1.Starters{Workflows: []string{"a.b-c", name}},
				Steps:           []v1alpha1.Step{{Name: "a", Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "a"}, Message: "m"}}},
			}}
			typed, err := client.New(cfg, client.Options{Scheme: v1alpha1.Scheme})
			require.NoError(t, err)
			err = typed.Create(t.Context(), wf, client.DryRunAll)
			require.ErrorContains(t, err, "spec.allowedStarters.workflows[1]: Invalid value", name)
			require.NotContains(t, err.Error(), "workflows[0]", name)
		}
	})

	t.Run("a review loop of stages", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join("..", "..", "internal", "compiler", "testdata", "review-loop.yaml"))
		require.NoError(t, err)
		var u unstructured.Unstructured
		require.NoError(t, yaml.Unmarshal(raw, &u.Object))
		u.SetNamespace("default")
		require.NoError(t, c.Create(t.Context(), &u, client.DryRunAll))
	})

	t.Run("fan-out of 50 branches and 50 items at once", func(t *testing.T) {
		typed, err := client.New(cfg, client.Options{Scheme: v1alpha1.Scheme})
		require.NoError(t, err)
		approve := v1alpha1.LeafStep{Name: "a", Approval: &v1alpha1.ApprovalStep{Policy: "p", Title: "t"}}
		branches := make([]v1alpha1.Branch, 50)
		for i := range branches {
			branches[i].Steps = []v1alpha1.LeafStep{{Name: fmt.Sprint("b", i), Approval: approve.Approval}}
		}
		wf := &v1alpha1.Workflow{
			Namespace: "default", Name: "fan-out",
			Spec: v1alpha1.WorkflowSpec{Steps: []v1alpha1.Step{
				{Name: "fan", Parallel: &v1alpha1.ParallelStep{Branches: branches}},
				{Name: "each", ForEach: &v1alpha1.ForEachStep{
					Items: "${{ input.prs }}", Concurrency: 50, OnFailure: v1alpha1.OnFailureContinue, Steps: []v1alpha1.LeafStep{approve},
				}},
			}},
		}
		require.NoError(t, typed.Create(t.Context(), wf, client.DryRunAll))
	})

	t.Run("a concurrency group is empty or a DNS label", func(t *testing.T) {
		for group, want := range map[string]string{
			"":                      "",
			strings.Repeat("g", 63): "",
			strings.Repeat("g", 64): "Too long",
			"team/pr":               "should match",
			"pr.review":             "should match",
			"PR":                    "should match",
			"${{ event.subject }}":  "should match",
		} {
			u := unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{
				"workflowRef": map[string]any{"name": "w"},
				"sources":     []any{map[string]any{"eventSourceRef": map[string]any{"name": "s"}}},
				"concurrency": map[string]any{"key": "k", "group": group},
			}}}
			u.SetAPIVersion("kworkflow.dev/v1alpha1")
			u.SetKind("WorkflowTrigger")
			u.SetNamespace("default")
			u.SetName("pr.review")
			err := c.Create(t.Context(), &u, client.DryRunAll)
			if want == "" {
				require.NoError(t, err, group)
				continue
			}
			require.ErrorContains(t, err, "spec.concurrency.group", group)
			require.ErrorContains(t, err, want, group)
		}
	})

	// A typed client sends an unset metav1.Duration as "0s", which means the default.
	t.Run("typed client leaves retention unset", func(t *testing.T) {
		typed, err := client.New(cfg, client.Options{Scheme: v1alpha1.Scheme})
		require.NoError(t, err)
		src := &v1alpha1.EventSource{
			Namespace: "default", Name: "typed",
			Spec: v1alpha1.EventSourceSpec{
				Direct:      &v1alpha1.DirectSource{SecretRef: &v1alpha1.SecretRef{Name: "s", Keys: []string{"k"}}},
				Correlation: &v1alpha1.Correlation{Keys: map[string]string{"commit": "${{ event.subject }}"}},
			},
		}
		require.NoError(t, typed.Create(t.Context(), src, client.DryRunAll))
	})

	// A list or map over its bound makes the API server skip the validation rules that fold
	// over it.
	t.Run("lists the rules fold over are bounded", func(t *testing.T) {
		typed, err := client.New(cfg, client.Options{Scheme: v1alpha1.Scheme})
		require.NoError(t, err)
		source := func(keys int) *v1alpha1.EventSource {
			src := &v1alpha1.EventSource{
				Namespace: "default", Name: "keys",
				Spec: v1alpha1.EventSourceSpec{
					Direct:      &v1alpha1.DirectSource{SecretRef: &v1alpha1.SecretRef{Name: "s", Keys: []string{"k"}}},
					Correlation: &v1alpha1.Correlation{Keys: map[string]string{}},
				},
			}
			for i := range keys {
				src.Spec.Correlation.Keys[fmt.Sprint("k", i)] = "${{ event.subject }}"
			}
			return src
		}
		trigger := func(sources int) *v1alpha1.WorkflowTrigger {
			tr := &v1alpha1.WorkflowTrigger{
				Namespace: "default", Name: "sources",
				Spec: v1alpha1.WorkflowTriggerSpec{WorkflowRef: v1alpha1.LocalRef{Name: "w"}},
			}
			for range sources {
				tr.Spec.Sources = append(tr.Spec.Sources, v1alpha1.TriggerSource{EventSourceRef: &v1alpha1.LocalRef{Name: "s"}})
			}
			return tr
		}
		for _, tc := range []struct {
			name      string
			at, after client.Object
		}{
			{"correlation keys", source(64), source(65)},
			{"trigger sources", trigger(50), trigger(51)},
		} {
			require.NoError(t, typed.Create(t.Context(), tc.at, client.DryRunAll), tc.name)
			err := typed.Create(t.Context(), tc.after, client.DryRunAll)
			require.ErrorContains(t, err, "Too many", tc.name)
			require.ErrorContains(t, err, "some validation rules were not checked", tc.name)
		}
	})

	// Alertmanager can send a Kubernetes token, so its source needs no shared secret.
	t.Run("alertmanager source without a secret", func(t *testing.T) {
		typed, err := client.New(cfg, client.Options{Scheme: v1alpha1.Scheme})
		require.NoError(t, err)
		src := &v1alpha1.EventSource{
			Namespace: "default", Name: "alertmanager",
			Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileAlertmanager}},
		}
		require.NoError(t, typed.Create(t.Context(), src, client.DryRunAll))
	})
}
