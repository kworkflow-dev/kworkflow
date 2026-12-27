package gateway

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/converter"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// ciSource is a webhook source whose events carry a commit key and a pull request key.
func ciSource(retention time.Duration) *v1alpha1.EventSource {
	return &v1alpha1.EventSource{
		Namespace: ns, Name: "ci",
		Spec: v1alpha1.EventSourceSpec{
			Webhook: &v1alpha1.WebhookSource{Profile: "github", SecretRef: &v1alpha1.SecretRef{Name: "hook", Keys: []string{"current"}}},
			Correlation: &v1alpha1.Correlation{
				Keys: map[string]string{
					"commit": "${{ event.data.repository.full_name + '@' + event.data.check_suite.head_sha }}",
					"pr":     "${{ event.data.check_suite.pull_requests.map(p, p.number) }}",
				},
				Retention: metav1.Duration{Duration: retention},
			},
		},
	}
}

const checkSuiteBody = `{"action":"completed","repository":{"full_name":"o/r"},` +
	`"check_suite":{"head_sha":"abc","conclusion":"success","pull_requests":[{"number":7},{"number":8},{"number":7}]}}`

func ciHook(h http.Handler, delivery, event, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/hooks/"+ns+"/ci", strings.NewReader(body))
	r.Header.Set("X-GitHub-Delivery", delivery)
	r.Header.Set("X-GitHub-Event", event)
	r.Header.Set("X-Hub-Signature-256", sign("new-key", body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func mailboxIDs(keys []engine.MailboxKey) []string {
	var out []string
	for _, k := range keys {
		out = append(out, k.ID())
	}
	return out
}

func TestCorrelationKeyDeadlineSkipsTheKey(t *testing.T) {
	expr.Stall = 2 * expr.EvalTimeout
	t.Cleanup(func() { expr.Stall = 0 })
	starter := &fakeStarter{}
	h := newServer(t, starter, ciSource(time.Hour), trigger("on-ci", "ci", "review"))
	unavailable := counted(t, "ci", "unavailable")
	w := ciHook(h, "d-1", "check_suite", checkSuiteBody)
	if w.Code != http.StatusAccepted || len(starter.starts) != 1 || unavailable() != 0 {
		t.Fatalf("status = %d, starts = %d, unavailable = %v, body = %s", w.Code, len(starter.starts), unavailable(), w.Body)
	}
	if in := starter.starts[0].input; len(in.Mailboxes) != 0 || len(in.Targets) != 1 {
		t.Fatalf("dispatch = %+v, want the trigger and no mailbox", in)
	}
}

func TestACorrelatedEventReachesOneMailboxPerKeyValue(t *testing.T) {
	starter := &fakeStarter{}
	h := newServer(t, starter, ciSource(time.Hour))
	accepted := counted(t, "ci", "accepted")
	w := ciHook(h, "d-1", "check_suite", checkSuiteBody)
	if w.Code != http.StatusAccepted || accepted() != 1 {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	if len(starter.starts) != 1 {
		t.Fatalf("starts = %d", len(starter.starts))
	}
	in := starter.starts[0].input
	want := []string{
		engine.MailboxKey{Namespace: ns, Source: "ci", Key: "commit", Value: "o/r@abc"}.ID(),
		engine.MailboxKey{Namespace: ns, Source: "ci", Key: "pr", Value: "7"}.ID(),
		engine.MailboxKey{Namespace: ns, Source: "ci", Key: "pr", Value: "8"}.ID(),
	}
	if got := mailboxIDs(in.Mailboxes); !slices.Equal(got, want) {
		t.Errorf("mailboxes = %v, want %v", got, want)
	}
	if res := outcome(t, w); !slices.Equal(res.Mailboxes, want) || len(res.Targets) != 0 {
		t.Errorf("result = %+v", res)
	}
	if in.Retention != time.Hour || in.Event["type"] != "check_suite.completed" {
		t.Errorf("retention %v, event %+v", in.Retention, in.Event)
	}
}

func TestAnEmptyListKeyReachesNoMailbox(t *testing.T) {
	src := ciSource(0)
	src.Spec.Correlation.Keys = map[string]string{"pr": "${{ event.data.sender.login in ['alice'] ? [7] : [] }}"}
	starter := &fakeStarter{}
	h := newServer(t, starter, src)
	for i, sender := range []string{"stranger", "alice"} {
		if w := ciHook(h, sender, "issue_comment", `{"action":"created","issue":{},"comment":{},"sender":{"login":"`+sender+`"}}`); w.Code >= 300 || len(starter.starts) != i {
			t.Errorf("%s: %d %s and %d dispatches, want one for alice alone", sender, w.Code, w.Body, len(starter.starts))
		}
	}
}

// A signed payload can hold a list as long as its body allows. The event keeps its first
// maxKeyValues values, and its dispatch input stays under Temporal's 2 MB payload limit,
// so the gateway can start it.
func TestALongListKeyIsCapped(t *testing.T) {
	src := ciSource(0)
	src.Spec.Correlation.Keys = map[string]string{"label": "${{ event.data.labels }}"}
	starter := &fakeStarter{}
	h := newServer(t, starter, src)
	labels := make([]string, 10_000)
	for i := range labels {
		labels[i] = fmt.Sprintf(`"%d-%s"`, i, strings.Repeat("x", 60))
	}
	w := ciHook(h, "d-1", "check_suite", `{"check_suite":{},"labels":[`+strings.Join(labels, ",")+`]}`)
	if w.Code != http.StatusAccepted || len(starter.starts) != 1 {
		t.Fatalf("status = %d, body = %.200s", w.Code, w.Body)
	}
	in := starter.starts[0].input
	if len(in.Mailboxes) != 10 || in.Mailboxes[9].Value != "9-"+strings.Repeat("x", 60) {
		t.Errorf("mailboxes = %d, want the first 10 values", len(in.Mailboxes))
	}
	payload, err := converter.GetDefaultDataConverter().ToPayload(in)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(payload.Data); n > 2<<20 {
		t.Errorf("dispatch input is %d bytes, over Temporal's 2 MB payload limit", n)
	}
}

func TestABrokenKeyDoesNotStopItsSiblings(t *testing.T) {
	src := ciSource(0)
	src.Spec.Correlation.Keys["pr"] = "${{ input.pr }}"
	starter := &fakeStarter{}
	h := newServer(t, starter, src)
	w := ciHook(h, "d-1", "check_suite", checkSuiteBody)
	if w.Code != http.StatusAccepted || len(starter.starts) != 1 {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	want := []string{engine.MailboxKey{Namespace: ns, Source: "ci", Key: "commit", Value: "o/r@abc"}.ID()}
	if got := mailboxIDs(starter.starts[0].input.Mailboxes); !slices.Equal(got, want) {
		t.Errorf("mailboxes = %v, want only the commit key's", got)
	}
}

func TestAnEventWithoutAKeyValueIsNoMatch(t *testing.T) {
	starter := &fakeStarter{}
	h := newServer(t, starter, ciSource(0))
	noMatch := counted(t, "ci", "noMatch")
	// A pull_request event has no check_suite, so both key expressions fail.
	w := ciHook(h, "d-1", "pull_request", prBody)
	if w.Code != http.StatusOK || outcome(t, w).Outcome != OutcomeNoMatch || noMatch() != 1 {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	if len(starter.starts) != 0 {
		t.Errorf("starts = %d", len(starter.starts))
	}
}

func TestAnEventCanStartARunAndReachAMailbox(t *testing.T) {
	starter := &fakeStarter{}
	h := newServer(t, starter, ciSource(0), trigger("on-suite", "ci", "review"))
	w := ciHook(h, "d-1", "check_suite", checkSuiteBody)
	if w.Code != http.StatusAccepted || len(starter.starts) != 1 {
		t.Fatalf("status = %d, starts = %d, body = %s", w.Code, len(starter.starts), w.Body)
	}
	in := starter.starts[0].input
	if len(in.Targets) != 1 || len(in.Mailboxes) != 3 {
		t.Fatalf("one start carries both: targets = %d, mailboxes = %d", len(in.Targets), len(in.Mailboxes))
	}
	if in.Retention != ir.MaxRetention {
		t.Errorf("retention = %v, want the default", in.Retention)
	}
	res := outcome(t, w)
	if len(res.Targets) != 1 || len(res.Mailboxes) != 3 {
		t.Errorf("result = %+v", res)
	}
}
