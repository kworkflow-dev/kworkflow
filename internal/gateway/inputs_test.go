package gateway

import (
	"bytes"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
)

// A trigger skips an event that gives its Workflow a wrong input. Another trigger still takes that event, the next
// event starts a run, and the sender gets a 2xx, so it doesn't send the event again.
func TestAnEventWithAWrongInputStartsNothing(t *testing.T) {
	wf := workflow("declared")
	wf.Spec.Inputs = []v1alpha1.WorkflowInput{{Name: "title"}, {Name: "issue", Type: v1alpha1.InputNumber}}
	declared := trigger("declared", "api", "declared", func(s *v1alpha1.WorkflowTriggerSpec) {
		s.Input = map[string]string{"title": "${{ event.data.title }}", "issue": "${{ event.data.issue }}"}
	})
	healthy := trigger("healthy", "api", "review")
	event := func(id, data string) string {
		return `{"id": "` + id + `", "source": "ci", "type": "x", "data": ` + data + `}`
	}
	for name, tt := range map[string]struct{ data, want string }{
		"another type": {`{"title": "t", "issue": "7"}`, `the input \"issue\" is of type string, not number`},
		"a null":       {`{"title": null, "issue": 7}`, `the input \"title\" is missing`},
	} {
		t.Run(name, func(t *testing.T) {
			for _, beside := range []bool{true, false} {
				var logs bytes.Buffer
				starter := &fakeStarter{}
				objects := []ctrlclient.Object{wf.DeepCopy(), declared.DeepCopy()}
				if beside {
					objects = append(objects, healthy.DeepCopy())
				}
				mux := http.NewServeMux()
				(&Gateway{Kube: newKube(t, objects...), Temporal: starter, Logger: slog.New(slog.NewTextHandler(&logs, nil))}).Routes(mux)
				skips := skipped(t, "api", "error")

				w := direct(mux, "new-key", event("e-1", tt.data))
				require.Less(t, w.Code, 300, w.Body)
				require.InDelta(t, 1, skips(), 0)
				require.Contains(t, logs.String(), "trigger skipped")
				require.Contains(t, strings.ReplaceAll(logs.String(), `\\`, `\`), tt.want)
				if beside {
					require.Len(t, starter.starts, 1)
					require.Len(t, starter.starts[0].input.Targets, 1)
					require.Equal(t, "healthy", starter.starts[0].input.Targets[0].Trigger)
				} else {
					require.Empty(t, starter.starts)
				}

				before := len(starter.starts)
				w = direct(mux, "new-key", event("e-2", `{"title": "t", "issue": 7}`))
				require.Equal(t, http.StatusAccepted, w.Code, w.Body)
				require.Len(t, starter.starts, before+1)
				targets := starter.starts[before].input.Targets
				require.Equal(t, "declared", targets[0].Trigger)
				require.Equal(t, map[string]any{"title": "t", "issue": 7.0}, targets[0].Input)
			}
		})
	}
}
