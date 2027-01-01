//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	kubeinterceptor "sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/people"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// onlyAlice holds a Person record for alice and no other.
type onlyAlice struct{}

func (onlyAlice) Lookup(_ context.Context, user string) (people.Answer, error) {
	if user != "alice" {
		return people.Answer{}, nil
	}
	return people.Answer{Person: &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: "alice"}}}, nil
}

func (onlyAlice) Account(context.Context, v1alpha1.Account) (people.Answer, error) {
	return people.Answer{}, nil
}

func (onlyAlice) Holds(context.Context, v1alpha1.AccountSystem) (bool, error) { return false, nil }

func (onlyAlice) Groups(_ context.Context, p *v1alpha1.Person) ([]string, string, error) {
	var groups []string
	for _, g := range p.Spec.Groups {
		groups = append(groups, string(g))
	}
	return groups, "", nil
}

// conversationRoutes serves the inbox to alice and bob, who may both talk to ns/agent. Bob may act for alice.
func conversationRoutes(tc client.Client) http.Handler {
	agent := &unstructured.Unstructured{}
	agent.SetGroupVersionKind(schema.GroupVersionKind{Group: "api.kagent.dev", Version: "v1alpha3", Kind: "Agent"})
	agent.SetNamespace("ns")
	agent.SetName("agent")
	kube := fake.NewClientBuilder().WithObjects(agent).WithInterceptorFuncs(kubeinterceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			obj.(*authorizationv1.SubjectAccessReview).Status.Allowed = true
			return nil
		},
	}).Build()
	mux := http.NewServeMux()
	(&inbox.Inbox{Temporal: tc, Impersonation: &inbox.Impersonators{Kube: kube}, People: onlyAlice{}, Tokens: inbox.Tokens{"alice-token": {User: "alice"}, "bob-token": {User: "bob"}}, Logger: slog.Default(),
		Conversations: &inbox.Conversations{Temporal: tc, Agents: kube, Access: &inbox.Impersonators{Kube: kube}}}).Routes(mux)
	return mux
}

// TestAConversationIsListedToItsCaller sends an agent a message as alice, waits for the reply,
// and lists the conversation as alice and as bob.
func TestAConversationIsListedToItsCaller(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{HostPort: temporalAddr, Namespace: temporalNS})
	if err := engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), temporalNS); err != nil {
		t.Fatal(err)
	}
	withFake(t, tc, func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: "TASK_STATE_COMPLETED", Text: "done"}} })
	mux := conversationRoutes(tc)
	call := func(method, path, user, body string, want int, out any) {
		t.Helper()
		req := httptest.NewRequest(method, "/v1/conversations/ns/agent"+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+user+"-token")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("%s %s as %s: %d %s", method, path, user, w.Code, w.Body)
		}
		if err := json.Unmarshal(w.Body.Bytes(), out); err != nil {
			t.Fatal(err)
		}
	}
	mine := inbox.ConversationItem{Key: fmt.Sprintf("list-%d", time.Now().UnixNano()), From: "alice"}
	call(http.MethodPost, "/"+mine.Key+"/messages", "alice", `{"text": "hi"}`, http.StatusAccepted, &struct{}{})
	waitFor(t, time.Minute, "the reply", func() bool {
		var read inbox.ConversationDetail
		call(http.MethodGet, "/"+mine.Key, "alice", "", http.StatusOK, &read)
		return len(read.Turns) == 1 && read.Turns[0].Reply == "done"
	})
	listed := func(user string) bool {
		var list struct{ Conversations []inbox.ConversationItem }
		call(http.MethodGet, "", user, "", http.StatusOK, &list)
		return slices.Contains(list.Conversations, mine)
	}
	waitFor(t, time.Minute, "alice's conversation in her list", func() bool { return listed("alice") })
	if listed("bob") {
		t.Error("bob's list has alice's conversation")
	}
}

// TestABridgesContextReachesTheAgent sends an agent two messages as bob, who acts for alice.
// Each has the whole thread, and the agent gets the part it hasn't had.
func TestABridgesContextReachesTheAgent(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{HostPort: temporalAddr, Namespace: temporalNS})
	if err := engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), temporalNS); err != nil {
		t.Fatal(err)
	}
	agent := withFake(t, tc, func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: "TASK_STATE_COMPLETED", Text: "done"}} })
	mux := conversationRoutes(tc)
	path := fmt.Sprintf("/v1/conversations/ns/agent/context-%d", time.Now().UnixNano())
	call := func(method, path, body string, want int) string {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer bob-token")
		req.Header.Set("Impersonate-User", "alice")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body)
		}
		return w.Body.String()
	}
	const root = `{"author": "B1", "kind": "bot", "at": "2026-12-23T10:00:00Z", "text": "Disk full"}`
	for i, body := range []string{
		`{"text": "why?", "context": {"at": "2026-12-23T10:01:00Z", "messages": [` + root + `]}}`,
		`{"text": "and now?", "context": {"at": "2026-12-23T10:03:00Z", "messages": [` + root + `,
			{"author": "alice", "kind": "person", "at": "2026-12-23T10:01:00Z", "text": "why?"},
			{"author": "U2", "kind": "unmapped", "at": "2026-12-23T10:02:00Z", "text": "side talk"}]}}`,
	} {
		call(http.MethodPost, path+"/messages", body, http.StatusAccepted)
		waitFor(t, time.Minute, "the reply", func() bool {
			read := call(http.MethodGet, path, "", http.StatusOK)
			if strings.Contains(read, "ontext") {
				t.Fatalf("a read returned the context: %s", read)
			}
			return strings.Count(read, `"reply":"done"`) == i+1
		})
	}
	var got []string
	for _, open := range agent.Opens() {
		text := open["parts"].([]map[string]any)[0]["text"].(string)
		got = append(got, text[strings.LastIndex(text, "\n")+1:])
	}
	want := []string{
		`{"from":"alice","via":"bob","text":"why?","context":{"omitted":0,"messages":[{"author":"B1","kind":"bot","at":"2026-12-23T10:00:00Z","text":"Disk full"}]}}`,
		`{"from":"alice","via":"bob","text":"and now?","context":{"omitted":0,"messages":[{"author":"U2","kind":"unmapped","at":"2026-12-23T10:02:00Z","text":"side talk"}]}}`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("the agent got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
