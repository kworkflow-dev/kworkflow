// Package testutil holds what tests share to run against a Temporal server under load.
package testutil

import (
	"cmp"
	"crypto/rand"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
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

// Temporal dials Temporal and closes the client when the test ends. An empty HostPort comes
// from TEMPORAL_ADDRESS, and an empty Namespace from TEMPORAL_NAMESPACE or else kworkflow.
// With no address, it skips the test. The server gets Scale(30s) to answer the dial, where
// the SDK gives it 5 s.
func Temporal(t testing.TB, opts client.Options) client.Client {
	t.Helper()
	opts.HostPort = cmp.Or(opts.HostPort, os.Getenv("TEMPORAL_ADDRESS"))
	if opts.HostPort == "" {
		t.Skip("needs a Temporal dev server at TEMPORAL_ADDRESS")
	}
	opts.Namespace = cmp.Or(opts.Namespace, os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")
	opts.ConnectionOptions.GetSystemInfoTimeout = Scale(30 * time.Second)
	c, err := client.Dial(opts)
	if err != nil {
		t.Fatalf("dial temporal: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// Queue returns a task queue named after the test, with a random suffix.
func Queue(t testing.TB) string {
	return strings.ReplaceAll(t.Name(), "/", "-") + "-" + rand.Text()[:8]
}
