package testutil

import (
	"cmp"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
)

// DeadlockTimeout is how long a workflow may go without yielding. TestTheWorkersOfTestsGetTheProductsLimit compares it
// with the worker's in cmd/kworkflow. The SDK's default of a second is too short for a loaded machine under the race
// detector.
const DeadlockTimeout = 5 * time.Second

// WorkflowEnv returns an environment of suite with DeadlockTimeout.
func WorkflowEnv(suite *testsuite.WorkflowTestSuite) *testsuite.TestWorkflowEnvironment {
	env := suite.NewTestWorkflowEnvironment() //nolint:forbidigo // The one that the linter sends tests to.
	env.SetWorkerOptions(worker.Options{DeadlockDetectionTimeout: DeadlockTimeout})
	return env
}

// Worker returns a worker with DeadlockTimeout, unless options has another.
func Worker(c client.Client, queue string, options worker.Options) worker.Worker {
	options.DeadlockDetectionTimeout = cmp.Or(options.DeadlockDetectionTimeout, DeadlockTimeout)
	return worker.New(c, queue, options) //nolint:forbidigo // The one that the linter sends tests to.
}

// Replayer returns a replayer without a limit, because the SDK can turn its limit of a second off but not change it.
func Replayer(t testing.TB) worker.WorkflowReplayer {
	t.Helper()
	r, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DisableDeadlockDetection: true}) //nolint:forbidigo // The one that the linter sends tests to.
	if err != nil {
		t.Fatal(err)
	}
	return r
}
