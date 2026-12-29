package testutil

import (
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
)

// DeadlockTimeout is how long a workflow may go without yielding, as in cmd/kworkflow. The SDK's default of a second
// is too short for a loaded machine under the race detector.
const DeadlockTimeout = 5 * time.Second

// WorkflowEnv returns an environment of suite with DeadlockTimeout.
func WorkflowEnv(suite *testsuite.WorkflowTestSuite) *testsuite.TestWorkflowEnvironment {
	env := suite.NewTestWorkflowEnvironment() //nolint:forbidigo // Every other test calls WorkflowEnv.
	env.SetWorkerOptions(worker.Options{DeadlockDetectionTimeout: DeadlockTimeout})
	return env
}

// Replayer returns a replayer without a limit, because the SDK can turn its limit of a second off but not change it.
func Replayer(t testing.TB) worker.WorkflowReplayer {
	t.Helper()
	r, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DisableDeadlockDetection: true})
	if err != nil {
		t.Fatal(err)
	}
	return r
}
