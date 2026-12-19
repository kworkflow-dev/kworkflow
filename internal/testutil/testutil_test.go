package testutil_test

import (
	"context"
	"crypto/rand"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"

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
	ns := "kworkflow-test-" + strings.ToLower(rand.Text()[:8])
	c := testutil.Temporal(t, client.Options{Namespace: ns})
	t.Cleanup(func() {
		_, _ = c.OperatorService().DeleteNamespace(context.Background(), &operatorservice.DeleteNamespaceRequest{Namespace: ns})
	})
	if _, err := c.WorkflowService().DescribeNamespace(t.Context(), &workflowservice.DescribeNamespaceRequest{Namespace: ns}); err != nil {
		t.Fatal(err)
	}
}
