package testutil_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

func TestScale(t *testing.T) {
	if got := testutil.Scale(time.Second); got != time.Second {
		t.Errorf("unset: Scale(1s) = %v, want 1s", got)
	}
	t.Setenv("KW_TEST_TIMEOUT_SCALE", "2")
	if got := testutil.Scale(time.Second); got != 2*time.Second {
		t.Errorf("2: Scale(1s) = %v, want 2s", got)
	}
	for _, bad := range []string{"two", "0", "-1", "NaN"} {
		t.Setenv("KW_TEST_TIMEOUT_SCALE", bad)
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: Scale didn't panic", bad)
				}
			}()
			testutil.Scale(time.Second)
		}()
	}
}

func TestQueueIsUniqueToTheTest(t *testing.T) {
	if a, b := testutil.Queue(t), testutil.Queue(t); a == b {
		t.Errorf("two queues are both %q", a)
	}
}

func TestTemporalRegistersAMissingNamespace(t *testing.T) {
	ns := newNamespace()
	usable(t, testutil.Temporal(t, client.Options{Namespace: ns}), ns)
}

// A real Temporal may refuse RegisterNamespace to a test's credentials.
func TestTemporalDoesNotRegisterAnExistingNamespace(t *testing.T) {
	addr := os.Getenv("TEMPORAL_ADDRESS")
	if addr == "" {
		t.Skip("needs a Temporal dev server at TEMPORAL_ADDRESS")
	}
	ns := newNamespace()
	nc, err := client.NewNamespaceClient(client.Options{HostPort: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	if err := nc.Register(t.Context(), &workflowservice.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)}); err != nil {
		t.Fatal(err)
	}
	deny := failRegister(func() error { return status.Error(codes.PermissionDenied, "register refused") })
	usable(t, testutil.Temporal(t, client.Options{Namespace: ns, ConnectionOptions: deny}), ns)
}

func TestTemporalRetriesAFailedRegistration(t *testing.T) {
	ns := newNamespace()
	var failed bool
	failOnce := failRegister(func() error {
		if failed {
			return nil
		}
		failed = true
		return status.Error(codes.DeadlineExceeded, "register timed out")
	})
	first := &fatalTB{TB: t}
	func() {
		defer func() { _ = recover() }()
		testutil.Temporal(first, client.Options{Namespace: ns, ConnectionOptions: failOnce})
	}()
	if !strings.Contains(first.fatal, "register timed out") {
		t.Fatalf("first call: fatal = %q, want the registration error", first.fatal)
	}
	usable(t, testutil.Temporal(t, client.Options{Namespace: ns, ConnectionOptions: failOnce}), ns)
}

func newNamespace() string { return "kworkflow-test-" + strings.ToLower(rand.Text()[:8]) }

// usable fails the test unless a call that names ns succeeds, and deletes ns when the test ends.
func usable(t *testing.T, c client.Client, ns string) {
	t.Helper()
	t.Cleanup(func() {
		_, _ = c.OperatorService().DeleteNamespace(context.Background(), &operatorservice.DeleteNamespaceRequest{Namespace: ns})
	})
	if _, err := c.OperatorService().ListSearchAttributes(t.Context(), &operatorservice.ListSearchAttributesRequest{Namespace: ns}); err != nil {
		t.Fatal(err)
	}
}

// failRegister returns connection options whose RegisterNamespace calls return fail's error,
// or reach the server when it returns nil.
func failRegister(fail func() error) client.ConnectionOptions {
	intercept := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if method == workflowservice.WorkflowService_RegisterNamespace_FullMethodName {
			if err := fail(); err != nil {
				return err
			}
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
	return client.ConnectionOptions{DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(intercept)}}
}

type fatalTB struct {
	testing.TB
	fatal string
}

func (f *fatalTB) Fatalf(format string, args ...any) {
	f.fatal = fmt.Sprintf(format, args...)
	panic(f.fatal)
}

func TestCPUTime(t *testing.T) {
	start := testutil.CPUTime()
	time.Sleep(50 * time.Millisecond)
	if idle := testutil.CPUTime() - start; idle > 25*time.Millisecond {
		t.Errorf("sleeping used %v of CPU", idle)
	}
	giveUp := time.Now().Add(testutil.Scale(time.Minute))
	start = testutil.CPUTime()
	for testutil.CPUTime()-start < 25*time.Millisecond {
		if time.Now().After(giveUp) {
			t.Fatalf("spinning for %v used only %v of CPU", testutil.Scale(time.Minute), testutil.CPUTime()-start)
		}
	}
}
