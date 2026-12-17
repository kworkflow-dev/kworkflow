package main

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/api/workflowservice/v1"
)

// TestProxyWorkerMethodsMatchTheAPI checks the chart's list of the methods only the worker may
// call against the WorkflowService in go.temporal.io/api: each method that polls for tasks,
// answers or heartbeats one, or takes a task token, is listed, and nothing else is.
func TestProxyWorkerMethodsMatchTheAPI(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "charts", "kagent-workflows", "files", "temporal-worker-methods.txt"))
	if err != nil {
		t.Fatal(err)
	}
	listed := strings.Fields(string(data))

	workerSide := regexp.MustCompile(`^Poll\w*TaskQueue$|^Respond|Heartbeat|Sticky|^ShutdownWorker$`)
	var want []string
	methods := workflowservice.File_temporal_api_workflowservice_v1_service_proto.Services().ByName("WorkflowService").Methods()
	for i := range methods.Len() {
		m := methods.Get(i)
		name := string(m.Name())
		if workerSide.MatchString(name) || m.Input().Fields().ByName("task_token") != nil {
			want = append(want, name)
		}
	}

	for _, name := range want {
		if !slices.Contains(listed, name) {
			t.Errorf("WorkflowService.%s polls, answers or heartbeats a task, so any client allowed it could decide a human task. Add it to charts/kagent-workflows/files/temporal-worker-methods.txt", name)
		}
	}
	for _, name := range listed {
		if !slices.Contains(want, name) {
			t.Errorf("charts/kagent-workflows/files/temporal-worker-methods.txt lists %s, which go.temporal.io/api's WorkflowService doesn't have as a worker method", name)
		}
	}
}
