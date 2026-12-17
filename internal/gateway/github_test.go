package gateway

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
)

func githubHook(h http.Handler, event, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/hooks/"+ns+"/github", strings.NewReader(body))
	r.Header.Set("X-GitHub-Delivery", "d-1")
	r.Header.Set("X-GitHub-Event", event)
	r.Header.Set("X-Hub-Signature-256", sign("new-key", body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

// GitHub signs only the body, so X-GitHub-Event must agree with it.
func TestAGitHubEventHeaderThatContradictsTheBodyIsRefused(t *testing.T) {
	const (
		review  = `{"action":"submitted","pull_request":{},"review":{},"sender":{"login":"bob"}}`
		comment = `{"action":"edited","issue":{},"comment":{},"sender":{"login":"bob"}}`
		suite   = `{"action":"completed","check_suite":{},"sender":{"login":"bob"}}`
	)
	tests := []struct{ name, event, body string }{
		{"a pull request as an issue", "issues", prBody},
		{"a review as a pull request", "pull_request", review},
		{"an issue comment as an issue", "issues", comment},
		{"a check suite as a check run", "check_run", suite},
		{"a pull request as a push", "push", prBody},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			starter := &fakeStarter{}
			h := newServer(t, starter, trigger("any", "github", "review"))
			if w := githubHook(h, tt.event, tt.body); w.Code != http.StatusBadRequest || len(starter.starts) != 0 {
				t.Errorf("status = %d, starts = %d, body = %s", w.Code, len(starter.starts), w.Body)
			}
		})
	}
}

func TestAGitHubEventsIDIsTheBodysHash(t *testing.T) {
	starter := &fakeStarter{}
	h := newServer(t, starter, trigger("any", "github", "review"))
	body := `{"action":"edited","issue":{},"comment":{},"sender":{"login":"bob"}}`
	if w := githubHook(h, "issue_comment", body); w.Code != http.StatusAccepted {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	event := starter.starts[0].input.Target(0).Run.Event
	if want := fmt.Sprintf("%x", sha256.Sum256([]byte(body))); event["id"] != want || event["type"] != "issue_comment.edited" {
		t.Errorf("event = %v, want id %s and type issue_comment.edited", event, want)
	}
}

// testdata/github-webhooks.json lists every webhook in GitHub's OpenAPI description, by
// event, with the top-level keys its payload requires and the keys it declares. It comes
// from api.github.com.json in github/rest-api-description at commit
// 102218dd3a61ac1f77d8df13b283560be9c91145. Regenerate it from a newer copy with:
//
//	jq -r '.components.schemas as $s
//	  | def body: if ."$ref" then $s[."$ref" | ltrimstr("#/components/schemas/")] | body
//	      elif .oneOf then .oneOf[] | body elif .anyOf then .anyOf[] | body else . end;
//	  [."x-webhooks" | to_entries[] | .key as $w | .value.post
//	    | .["x-github"].subcategory as $e
//	    | .requestBody.content."application/json".schema | body
//	    | {$e, webhook: $w, required: (.required // [] | sort), properties: (.properties | keys)}]
//	  | group_by(.e)
//	  | map("  \(.[0].e | tojson): [\n" + (map("    " + (del(.e) | tojson)) | join(",\n")) + "\n  ]")
//	  | "{\n" + join(",\n") + "\n}"' api.github.com.json > testdata/github-webhooks.json
func TestGitHubWebhookPayloadsPassOnlyAsTheirOwnEvent(t *testing.T) {
	raw, err := os.ReadFile("testdata/github-webhooks.json")
	if err != nil {
		t.Fatal(err)
	}
	var webhooks map[string][]struct {
		Webhook              string
		Required, Properties []string
	}
	if err := json.Unmarshal(raw, &webhooks); err != nil {
		t.Fatal(err)
	}
	parse := webhookProfiles[v1alpha1.ProfileGitHub].parse
	for event, variants := range webhooks {
		for _, v := range variants {
			// The fewest and the most keys a payload of this webhook can have.
			for _, keys := range [][]string{v.Required, v.Properties} {
				fields := map[string]any{}
				for _, k := range keys {
					fields[k] = map[string]any{}
				}
				body, _ := json.Marshal(fields)
				h := http.Header{}
				h.Set("X-GitHub-Event", event)
				if _, err := parse("ns/s", h, body); err != nil {
					t.Errorf("%s with keys %v was refused: %v", v.Webhook, keys, err)
				}
				for other := range githubEventShapes {
					if other == event {
						continue
					}
					h.Set("X-GitHub-Event", other)
					if _, err := parse("ns/s", h, body); err == nil {
						t.Errorf("%s with keys %v passed as %s", v.Webhook, keys, other)
					}
				}
			}
		}
	}
}

func TestTheSkillListsTheGitHubEventShapes(t *testing.T) {
	codes := func(keys []string) string {
		quoted := make([]string, len(keys))
		for i, k := range keys {
			quoted[i] = "`" + k + "`"
		}
		return strings.Join(quoted, ", ")
	}
	var table strings.Builder
	table.WriteString("| `X-GitHub-Event` | The body has | The body doesn't have |\n|---|---|---|\n")
	for _, event := range slices.Sorted(maps.Keys(githubEventShapes)) {
		shape := githubEventShapes[event]
		fmt.Fprintf(&table, "| `%s` | %s | %s |\n", event, codes(shape.has), codes(shape.lacks))
	}
	doc, err := os.ReadFile("../../skills/kagent-workflows/references/events.md")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(doc), table.String()+"\n") {
		t.Errorf("references/events.md doesn't have this table:\n%s", table.String())
	}
}
