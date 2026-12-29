package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"flag"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// testCA signs certificates for a Temporal frontend that requires mutual TLS.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newTestCA(t *testing.T) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &testCA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// issue returns a certificate and key in PEM for name, as a server or as a client.
func (ca *testCA) issue(t *testing.T, name string, server bool) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	if server {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		tmpl.DNSNames = []string{name}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

// mtlsFrontend serves the health check a Temporal client makes, only to clients with a
// certificate from ca, and records the common name of each client that connects.
type mtlsFrontend struct {
	addr  string
	mu    sync.Mutex
	seen  []string
	conns []net.Conn
}

func newMTLSFrontend(t *testing.T, ca *testCA) *mtlsFrontend {
	t.Helper()
	certPEM, keyPEM := ca.issue(t, "temporal.test", true)
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	f := &mtlsFrontend{}
	conf := &tls.Config{
		Certificates: []tls.Certificate{pair},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
		VerifyConnection: func(cs tls.ConnectionState) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.seen = append(f.seen, cs.PeerCertificates[0].Subject.CommonName)
			return nil
		},
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f.addr = lis.Addr().String()
	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(conf)))
	hs := health.NewServer()
	hs.SetServingStatus("temporal.api.workflowservice.v1.WorkflowService", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, hs)
	workflowservice.RegisterWorkflowServiceServer(srv, workflowservice.UnimplementedWorkflowServiceServer{})
	go func() { _ = srv.Serve(trackingListener{lis, f}) }()
	t.Cleanup(srv.Stop)
	return f
}

type trackingListener struct {
	net.Listener
	f *mtlsFrontend
}

func (l trackingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.f.mu.Lock()
		l.f.conns = append(l.f.conns, c)
		l.f.mu.Unlock()
	}
	return c, err
}

func (f *mtlsFrontend) drop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.conns {
		_ = c.Close()
	}
	f.conns = nil
}

func (f *mtlsFrontend) clients() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.seen...)
}

func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// temporalClient builds a client from the environment the way every component does.
func temporalClient(t *testing.T) client.Client {
	t.Helper()
	var c commonFlags
	fs := flag.NewFlagSet("tls", flag.PanicOnError)
	c.register(fs)
	if err := parse(fs, nil); err != nil {
		t.Fatal(err)
	}
	opts, err := c.temporal(t.Context(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	tc, err := client.NewLazyClient(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tc.Close)
	return tc
}

// slowFrontend takes 6 seconds to answer a client's first call, 1 more than the SDK waits by default.
type slowFrontend struct {
	workflowservice.UnimplementedWorkflowServiceServer
}

func (slowFrontend) GetSystemInfo(ctx context.Context, _ *workflowservice.GetSystemInfoRequest) (*workflowservice.GetSystemInfoResponse, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(6 * time.Second):
		return &workflowservice.GetSystemInfoResponse{}, nil
	}
}

func TestADialWaitsForASlowTemporal(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	workflowservice.RegisterWorkflowServiceServer(srv, slowFrontend{})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	c := commonFlags{address: lis.Addr().String(), namespace: "kworkflow"}
	opts, err := c.temporal(t.Context(), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	tc, err := dial(opts)
	require.NoError(t, err)
	tc.Close()
}

func TestAWorkerCountsOnceTemporalHasTheResult(t *testing.T) {
	testutil.Temporal(t, client.Options{Namespace: testNamespace})
	c := commonFlags{address: os.Getenv("TEMPORAL_ADDRESS"), namespace: testNamespace}
	opts, err := c.temporal(t.Context(), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	tc, err := dial(opts)
	require.NoError(t, err)
	t.Cleanup(tc.Close)
	queue := testutil.Queue(t)
	var counted atomic.Bool
	w := testutil.Worker(tc, queue, worker.Options{})
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context) (bool, error) {
		metrics.InWorkflow(ctx, func() { counted.Store(true) })
		return counted.Load(), nil
	}, workflow.RegisterOptions{Name: "counts"})
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	run, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: queue, TaskQueue: queue}, "counts")
	require.NoError(t, err)
	var early bool
	require.NoError(t, run.Get(t.Context(), &early))
	require.False(t, early, "it counted while the task still ran")
	require.Eventually(t, counted.Load, testutil.Scale(5*time.Second), 10*time.Millisecond)
}

func checkHealth(t *testing.T, tc client.Client) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := tc.CheckHealth(ctx, nil)
	return err
}

// A frontend that requires mutual TLS refuses a plaintext client and a client without a
// certificate, and answers one with a certificate from its CA. Plaintext stays the default.
func TestTemporalMutualTLS(t *testing.T) {
	ca := newTestCA(t)
	frontend := newMTLSFrontend(t, ca)
	dir := t.TempDir()
	caPath, certPath, keyPath := filepath.Join(dir, "ca.crt"), filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	writeFile(t, caPath, ca.pem)
	certPEM, keyPEM := ca.issue(t, "kworkflow", false)
	writeFile(t, certPath, certPEM)
	writeFile(t, keyPath, keyPEM)
	t.Setenv("TEMPORAL_ADDRESS", frontend.addr)

	t.Run("plaintext by default", func(t *testing.T) {
		if err := checkHealth(t, temporalClient(t)); err == nil {
			t.Error("a plaintext client reached a TLS frontend")
		}
	})
	t.Setenv("TEMPORAL_TLS_SERVER_CA_CERT_PATH", caPath)
	t.Setenv("TEMPORAL_TLS_SERVER_NAME", "temporal.test")
	t.Run("TLS without a client certificate", func(t *testing.T) {
		if err := checkHealth(t, temporalClient(t)); err == nil {
			t.Error("a client without a certificate passed mutual TLS")
		}
	})
	t.Setenv("TEMPORAL_TLS_CLIENT_CERT_PATH", certPath)
	t.Setenv("TEMPORAL_TLS_CLIENT_KEY_PATH", keyPath)
	t.Run("mutual TLS", func(t *testing.T) {
		if err := checkHealth(t, temporalClient(t)); err != nil {
			t.Errorf("a client with a certificate from the CA was refused: %v", err)
		}
	})
}

// cert-manager rewrites a Secret's files when it renews the certificate. A client that is
// already running presents the new pair the next time it connects.
func TestTemporalClientCertificateRotates(t *testing.T) {
	ca := newTestCA(t)
	frontend := newMTLSFrontend(t, ca)
	dir := t.TempDir()
	caPath, certPath, keyPath := filepath.Join(dir, "ca.crt"), filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	writeFile(t, caPath, ca.pem)
	certPEM, keyPEM := ca.issue(t, "before", false)
	writeFile(t, certPath, certPEM)
	writeFile(t, keyPath, keyPEM)
	t.Setenv("TEMPORAL_ADDRESS", frontend.addr)
	t.Setenv("TEMPORAL_TLS_SERVER_CA_CERT_PATH", caPath)
	t.Setenv("TEMPORAL_TLS_SERVER_NAME", "temporal.test")
	t.Setenv("TEMPORAL_TLS_CLIENT_CERT_PATH", certPath)
	t.Setenv("TEMPORAL_TLS_CLIENT_KEY_PATH", keyPath)
	tc := temporalClient(t)
	if err := checkHealth(t, tc); err != nil {
		t.Fatal(err)
	}

	certPEM, keyPEM = ca.issue(t, "after", false)
	writeFile(t, certPath, certPEM)
	writeFile(t, keyPath, keyPEM)
	frontend.drop()
	deadline := time.Now().Add(10 * time.Second)
	for checkHealth(t, tc) != nil && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	if got := frontend.clients(); len(got) < 2 || got[0] != "before" || got[len(got)-1] != "after" {
		t.Errorf("client certificates the frontend saw = %v, want before, then after", got)
	}
}
