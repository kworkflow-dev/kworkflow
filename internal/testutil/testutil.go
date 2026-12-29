// Package testutil holds what tests share to run against a Temporal server under load.
package testutil

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

// Scale multiplies a test's timeout by KW_TEST_TIMEOUT_SCALE, a float that defaults to 1,
// so a slow machine can give tests more time. It panics on a value that isn't a positive
// number (TestScale). Apply it to a test's own waits. Don't apply it to a product constant.
func Scale(d time.Duration) time.Duration {
	s := os.Getenv("KW_TEST_TIMEOUT_SCALE")
	if s == "" {
		return d
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || !(f > 0) {
		panic(fmt.Sprintf("KW_TEST_TIMEOUT_SCALE=%q: want a positive number", s))
	}
	return time.Duration(float64(d) * f)
}

// Idle says whether the workflow id has no activity and no workflow task open. A test waits for this before it stops a
// worker, because an activity of a stopped worker holds up its workflow until it times out. One that only waits to run
// again holds up nothing, such as the call that keeps a thread's status.
func Idle(ctx context.Context, c client.Client, id string) bool {
	d, err := c.DescribeWorkflow(ctx, id, "")
	return err == nil && d.RawResponse.PendingWorkflowTask == nil && !slices.ContainsFunc(d.RawResponse.PendingActivities, func(a *workflowpb.PendingActivityInfo) bool {
		return a.GetState() != enumspb.PENDING_ACTIVITY_STATE_SCHEDULED || a.GetLastFailure().GetApplicationFailureInfo().GetCategory() != enumspb.APPLICATION_ERROR_CATEGORY_BENIGN
	})
}

// Temporal dials Temporal and closes the client when the test ends. An empty HostPort comes
// from TEMPORAL_ADDRESS, and an empty Namespace from TEMPORAL_NAMESPACE or else kworkflow.
// With no address, it skips the test. It registers the namespace only when DescribeNamespace
// reports it missing (TestTemporalRegistersAMissingNamespace,
// TestTemporalDoesNotRegisterAnExistingNamespace), and after a failed registration the next
// call tries again (TestTemporalRetriesAFailedRegistration).
// Like the product's connections, the client has metrics.HoldUntilAccepted.
// The server gets Scale(30s) to answer the dial, where the SDK gives it 5 s.
func Temporal(t testing.TB, opts client.Options) client.Client {
	t.Helper()
	opts.HostPort = cmp.Or(opts.HostPort, os.Getenv("TEMPORAL_ADDRESS"))
	if opts.HostPort == "" {
		t.Skip("needs a Temporal dev server at TEMPORAL_ADDRESS")
	}
	opts.Namespace = cmp.Or(opts.Namespace, os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")
	opts.ConnectionOptions.DialOptions = slices.Concat([]grpc.DialOption{grpc.WithChainUnaryInterceptor(metrics.HoldUntilAccepted)}, opts.ConnectionOptions.DialOptions)
	opts.ConnectionOptions.GetSystemInfoTimeout = Scale(30 * time.Second)
	c, err := client.Dial(opts)
	if err != nil {
		t.Fatalf("dial temporal: %v", err)
	}
	t.Cleanup(c.Close)
	if err := ensureNamespace(c, opts.HostPort, opts.Namespace); err != nil {
		t.Fatalf("register namespace %s: %v", opts.Namespace, err)
	}
	return c
}

var (
	registeredMu sync.Mutex
	registered   = map[string]bool{}
)

func ensureNamespace(c client.Client, hostPort, ns string) error {
	key := hostPort + "/" + ns
	registeredMu.Lock()
	defer registeredMu.Unlock()
	if registered[key] {
		return nil
	}
	if err := register(c, ns); err != nil {
		return err
	}
	registered[key] = true
	return nil
}

func register(c client.Client, ns string) error {
	ctx, cancel := context.WithTimeout(context.Background(), Scale(30*time.Second))
	defer cancel()
	_, err := c.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns})
	if _, ok := errors.AsType[*serviceerror.NamespaceNotFound](err); !ok {
		return err
	}
	_, err = c.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	if _, ok := errors.AsType[*serviceerror.NamespaceAlreadyExists](err); err != nil && !ok {
		return err
	}
	// The frontend caches the NotFound that DescribeNamespace saw. On the dev server the entry
	// lasted 700 ms, and calls that name the namespace fail until it expires.
	for {
		_, err := c.OperatorService().ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{Namespace: ns})
		if _, ok := errors.AsType[*serviceerror.NamespaceNotFound](err); !ok {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("namespace not usable after registering it: %w", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// Queue returns a task queue named after the test, with a random suffix.
func Queue(t testing.TB) string {
	return strings.ReplaceAll(t.Name(), "/", "-") + "-" + rand.Text()[:8]
}
