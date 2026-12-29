//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// inboxClient is the inbox API of the server at base, as the user token names.
type inboxClient struct {
	t     *testing.T
	base  string
	token string
}

func (c inboxClient) Tasks() []inbox.TaskItem {
	c.t.Helper()
	req, _ := http.NewRequest(http.MethodGet, c.base+"/v1/tasks", nil)
	req.Header.Set("Authorization", "Bearer "+c.token)
	var status int
	var body string
	waitFor(c.t, 30*time.Second, "an answer to the task list other than 503", func() bool {
		status, body = do(c.t, req)
		return status != http.StatusServiceUnavailable
	})
	if status != http.StatusOK {
		c.t.Fatalf("list tasks: %d %s", status, body)
	}
	var out struct {
		Tasks []inbox.TaskItem `json:"tasks"`
	}
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		c.t.Fatal(err)
	}
	return out.Tasks
}

func (c inboxClient) WaitFor(kind, workflow string) inbox.TaskItem {
	c.t.Helper()
	var found inbox.TaskItem
	// If the worker crashes while it opens an agent's task, Temporal repeats the call only after 3 minutes.
	waitFor(c.t, 6*time.Minute, "a "+kind+" task for "+workflow, func() bool {
		for _, task := range c.Tasks() {
			if task.Kind == kind && task.Workflow == workflow {
				found = task
				return true
			}
		}
		return false
	})
	return found
}

func (c inboxClient) Respond(id string, body map[string]any) (int, string) {
	c.t.Helper()
	withID := maps.Clone(body)
	withID["id"] = id
	data, _ := json.Marshal(withID)
	req, _ := http.NewRequest(http.MethodPost, c.base+"/v1/tasks/respond", bytes.NewReader(data))
	req.Header.Set("Authorization", "Bearer "+c.token)
	return do(c.t, req)
}

// Run reads the run with workflow ID id, and reports the status when it isn't 200.
func (c inboxClient) Run(id string) (inbox.RunDetail, int) {
	c.t.Helper()
	req, _ := http.NewRequest(http.MethodGet, c.base+"/v1/runs/"+strings.TrimPrefix(id, "run/"), nil)
	req.Header.Set("Authorization", "Bearer "+c.token)
	status, body := do(c.t, req)
	var v inbox.RunDetail
	if status == http.StatusOK {
		if err := json.Unmarshal([]byte(body), &v); err != nil {
			c.t.Fatal(err)
		}
	}
	return v, status
}

// Message sends text to the run with workflow ID id.
func (c inboxClient) Message(id, text string) (int, string) {
	c.t.Helper()
	data, _ := json.Marshal(map[string]string{"text": text})
	req, _ := http.NewRequest(http.MethodPost, c.base+"/v1/runs/"+strings.TrimPrefix(id, "run/")+"/messages", bytes.NewReader(data))
	req.Header.Set("Authorization", "Bearer "+c.token)
	return do(c.t, req)
}

// Interrupt ends the turn of the agent that works in the run with workflow ID id, for the message with number.
func (c inboxClient) Interrupt(id string, number int) (int, string) {
	c.t.Helper()
	req, _ := http.NewRequest(http.MethodPost, c.base+"/v1/runs/"+strings.TrimPrefix(id, "run/")+"/interrupt", strings.NewReader(fmt.Sprintf(`{"message": %d}`, number)))
	req.Header.Set("Authorization", "Bearer "+c.token)
	return do(c.t, req)
}

// Ask sends text to the run with workflow ID id, for the run's agent to answer.
func (c inboxClient) Ask(id, text string) inbox.AskedMessage {
	c.t.Helper()
	data, _ := json.Marshal(map[string]any{"text": text, "answer": true})
	req, _ := http.NewRequest(http.MethodPost, c.base+"/v1/runs/"+strings.TrimPrefix(id, "run/")+"/messages", bytes.NewReader(data))
	req.Header.Set("Authorization", "Bearer "+c.token)
	status, body := do(c.t, req)
	var out inbox.AskedMessage
	if status != http.StatusAccepted || json.Unmarshal([]byte(body), &out) != nil {
		c.t.Fatalf("ask the run's agent: %d %s, want 202", status, body)
	}
	return out
}

// Answers reads the turns of the run's agent after the one numbered after.
func (c inboxClient) Answers(id string, after int) []engine.Turn {
	c.t.Helper()
	req, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/v1/runs/%s/messages?after=%d", c.base, strings.TrimPrefix(id, "run/"), after), nil)
	req.Header.Set("Authorization", "Bearer "+c.token)
	status, body := do(c.t, req)
	var out inbox.ConversationDetail
	if status != http.StatusOK || json.Unmarshal([]byte(body), &out) != nil {
		c.t.Fatalf("read the agent's answers: %d %s, want 200", status, body)
	}
	return out.Turns
}

// Cancel asks the run whose workflow ID is id to stop.
func (c inboxClient) Cancel(id string) (int, string) {
	c.t.Helper()
	req, _ := http.NewRequest(http.MethodPost, c.base+"/v1/runs/"+strings.TrimPrefix(id, "run/")+"/cancel", nil)
	req.Header.Set("Authorization", "Bearer "+c.token)
	return do(c.t, req)
}

// Runs are the newest runs the caller may read.
func (c inboxClient) Runs() []inbox.RunItem {
	c.t.Helper()
	req, _ := http.NewRequest(http.MethodGet, c.base+"/v1/runs", nil)
	req.Header.Set("Authorization", "Bearer "+c.token)
	status, body := do(c.t, req)
	var out struct{ Runs []inbox.RunItem }
	if err := json.Unmarshal([]byte(body), &out); err != nil || status != http.StatusOK {
		c.t.Fatalf("list runs: %d %s", status, body)
	}
	return out.Runs
}

// Requests are the phrases that person may use in ns to ask for a run, through a bridge.
func (c inboxClient) Requests(ns, person string) []inbox.RequestItem {
	c.t.Helper()
	req, _ := http.NewRequest(http.MethodGet, c.base+"/v1/requests/"+ns, nil)
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Impersonate-User", person)
	status, body := do(c.t, req)
	var out struct{ Requests []inbox.RequestItem }
	if err := json.Unmarshal([]byte(body), &out); err != nil || status != http.StatusOK {
		c.t.Fatalf("list the requests of %s: %d %s", person, status, body)
	}
	return out.Requests
}

// StartAsked starts a run from item for person, as the Slack bridge does in thread.
func (c inboxClient) StartAsked(ns string, item inbox.RequestItem, input map[string]any, person, thread string) (int, string) {
	c.t.Helper()
	return c.start(ns, item.Workflow, map[string]any{"input": input, "id": thread, "version": item.Version, "thread": thread}, person)
}

// Start starts a run of the Workflow ns/name with input, and returns the status and the run's
// workflow ID, or the body when the status isn't 200 or 201. impersonate names the person
// the caller starts it for.
func (c inboxClient) Start(ns, name string, input map[string]any, impersonate string) (int, string) {
	c.t.Helper()
	return c.start(ns, name, map[string]any{"input": input}, impersonate)
}

func (c inboxClient) start(ns, name string, asked map[string]any, impersonate string) (int, string) {
	c.t.Helper()
	data, _ := json.Marshal(asked)
	req, _ := http.NewRequest(http.MethodPost, c.base+"/v1/runs/"+ns+"/"+name, bytes.NewReader(data))
	req.Header.Set("Authorization", "Bearer "+c.token)
	if impersonate != "" {
		req.Header.Set("Impersonate-User", impersonate)
	}
	status, body := do(c.t, req)
	var out struct{ ID string }
	if json.Unmarshal([]byte(body), &out) == nil && out.ID != "" {
		return status, out.ID
	}
	return status, body
}
