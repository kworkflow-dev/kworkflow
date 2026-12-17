//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/types/known/emptypb"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"

	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/ir"
	"github.com/jayaras/kagent-workflows/test/inboxkey"
)

const proxyName = "kw-temporal-proxy.kagent-workflows.svc"

// TestOnlyTheWorkerPollsThroughTheProxy runs Envoy with the config the chart renders, in front
// of the dev server, and checks that only the worker's certificate can poll for or answer a
// task (#295).
func TestOnlyTheWorkerPollsThroughTheProxy(t *testing.T) {
	envoy, err := exec.LookPath(env("KW_E2E_ENVOY", "envoy"))
	if err != nil {
		t.Skip("needs envoy on PATH, or KW_E2E_ENVOY")
	}
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	dir := t.TempDir()

	ca := newCA(t)
	certs := map[string]tls.Certificate{}
	for _, p := range []string{"worker", "server", "authoring", "controller"} {
		certs[p] = ca.issue(t, nil, "spiffe://cluster.local/ns/kagent-workflows/sa/kw-"+p)
	}
	certs["other CA"] = newCA(t).issue(t, nil, "spiffe://cluster.local/ns/kagent-workflows/sa/kw-worker")
	certs["worker's name as a DNS SAN"] = ca.issue(t, []string{"spiffe://cluster.local/ns/kagent-workflows/sa/kw-worker"}, "")
	proxyCerts := filepath.Join(dir, "temporal-proxy")
	first := ca.issue(t, []string{proxyName}, "")
	ca.writeSecret(t, proxyCerts, "a", first)

	addr := freePort(t)
	startProxy(t, envoy, dir, proxyCerts, addr, freePort(t), true)
	ns, direct := temporalNamespace(t, ctx, "proxy")
	tlsFor := func(cert *tls.Certificate) *tls.Config {
		conf := &tls.Config{RootCAs: ca.pool, ServerName: proxyName}
		if cert != nil {
			conf.Certificates = []tls.Certificate{*cert}
		}
		return conf
	}
	dialAs := func(process, addr string) client.Client {
		cert := certs[process]
		c, err := client.Dial(client.Options{HostPort: addr, Namespace: ns, ConnectionOptions: client.ConnectionOptions{TLS: tlsFor(&cert)}})
		if err != nil {
			t.Fatalf("dial the proxy as the %s: %v", process, err)
		}
		t.Cleanup(c.Close)
		return c
	}

	// The worker registers its search attributes through OperatorService at startup.
	workerClient := dialAs("worker", addr)
	if err := engine.RegisterSearchAttributes(ctx, workerClient.OperatorService(), ns); err != nil {
		t.Fatalf("the worker can't register search attributes through the proxy: %v", err)
	}
	server := dialAs("server", addr)
	if _, err := server.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns}); err != nil {
		t.Fatalf("the server can't describe the namespace through the proxy: %v", err)
	}
	id := "proxy-human-" + ns
	run, err := server.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: engine.TaskQueue}, engine.HumanTaskWorkflowName, engine.TaskInput{
		Namespace: "ns", Workflow: "proxy", Step: "s", Kind: engine.KindApproval, Title: "T",
		Policy: ir.Policy{Users: []string{"alice"}},
	})
	if err != nil {
		t.Fatalf("the server can't start a run through the proxy: %v", err)
	}

	methods, err := os.ReadFile(filepath.Join("..", "..", "charts", "kagent-workflows", "files", "temporal-worker-methods.txt"))
	if err != nil {
		t.Fatal(err)
	}
	// Read from server v1.32.2: in a global namespace, AdminService/ReapplyEvents can add a
	// forged child completion to a run's history. OperatorService can delete the namespace.
	workerOnly := []string{
		"/temporal.server.api.adminservice.v1.AdminService/ReapplyEvents",
		"/temporal.api.operatorservice.v1.OperatorService/DeleteNamespace",
		"/unknown.v1.Service/Method",
	}
	for m := range strings.FieldsSeq(string(methods)) {
		workerOnly = append(workerOnly, "/temporal.api.workflowservice.v1.WorkflowService/"+m)
	}
	for _, process := range []string{"server", "authoring", "controller", "worker's name as a DNS SAN"} {
		t.Run("the "+process+" can't poll or answer", func(t *testing.T) {
			c := dialAs(process, addr)
			denied := func(call string, err error) {
				t.Helper()
				if serviceerror.ToStatus(err).Code() != codes.PermissionDenied {
					t.Errorf("%s as the %s: %v, want PermissionDenied", call, process, err)
				}
			}
			// Another queue, so that without the rule this poll waits out its timeout and leaves the
			// human task to the rogue worker below.
			pollCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_, err := c.WorkflowService().PollWorkflowTaskQueue(pollCtx, &workflowservice.PollWorkflowTaskQueueRequest{
				Namespace: ns, TaskQueue: &taskqueue.TaskQueue{Name: "proxy-probe"},
			})
			denied("PollWorkflowTaskQueue", err)
			_, err = c.WorkflowService().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: ns, TaskToken: []byte("forged"),
			})
			denied("RespondWorkflowTaskCompleted with a forged token", err)
			_, err = c.WorkflowService().RespondActivityTaskCompletedById(ctx, &workflowservice.RespondActivityTaskCompletedByIdRequest{
				Namespace: ns, WorkflowId: id, ActivityId: "1",
			})
			denied("RespondActivityTaskCompletedById", err)

			cert := certs[process]
			conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(tlsFor(&cert))))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			for _, path := range workerOnly {
				denied(path, conn.Invoke(ctx, path, &emptypb.Empty{}, &emptypb.Empty{}))
			}
			if _, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}); serviceerror.ToStatus(err).Code() == codes.PermissionDenied {
				t.Errorf("the %s's health check: %v", process, err)
			}

			// The rogue worker from #295, which approves every task it gets.
			w := worker.New(c, engine.TaskQueue, worker.Options{})
			w.RegisterWorkflowWithOptions(func(workflow.Context, engine.TaskInput) (engine.Decision, error) {
				return engine.Decision{Approved: true, Responder: "rogue"}, nil
			}, workflow.RegisterOptions{Name: engine.HumanTaskWorkflowName})
			if err := w.Start(); err == nil {
				time.Sleep(5 * time.Second)
				w.Stop()
			}
			if n := completedWorkflowTasks(t, ctx, direct, id); n != 0 {
				t.Errorf("the %s's worker completed %d workflow tasks of the human task", process, n)
			}
		})
	}

	t.Run("a client without a certificate from the CA can't connect", func(t *testing.T) {
		other := certs["other CA"]
		for name, conf := range map[string]*tls.Config{"no certificate": tlsFor(nil), "another CA's": tlsFor(&other)} {
			// Under TLS 1.3 the client learns of the refusal on its first read, as an alert or a
			// closed connection depending on timing. A connection Envoy accepted would wait for
			// the HTTP/2 preface instead, and the read would time out.
			conn, err := tls.Dial("tcp", addr, conf)
			if err == nil {
				_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
				_, err = conn.Read(make([]byte, 1))
				conn.Close()
			}
			if ne, ok := errors.AsType[net.Error](err); err == nil || ok && ne.Timeout() {
				t.Errorf("a client with %s: %v, want the proxy to refuse the handshake", name, err)
			}
		}
	})

	t.Run("the worker decides the task", func(t *testing.T) {
		c := workerClient
		w := worker.New(c, engine.TaskQueue, worker.Options{})
		engine.Register(w, &engine.Activities{Temporal: c}, inboxkey.Keys)
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		defer w.Stop()
		if _, err := server.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
			WorkflowID: id, UpdateName: engine.RespondUpdate, WaitForStage: client.WorkflowUpdateStageCompleted,
			Args: []any{inboxkey.Sign(workflow.Execution{ID: id, RunID: run.GetRunID()}, engine.Response{Responder: "alice", Approved: true})},
		}); err != nil {
			t.Fatal(err)
		}
		var d engine.Decision
		if err := run.Get(ctx, &d); err != nil {
			t.Fatal(err)
		}
		if d.Responder != "alice" || !d.Approved {
			t.Errorf("decision = %+v, want alice's approval", d)
		}
	})

	t.Run("with enforce off, it only counts what it would refuse", func(t *testing.T) {
		shadow, admin := freePort(t), freePort(t)
		shadowDir := filepath.Join(dir, "shadow")
		if err := os.Mkdir(shadowDir, 0o700); err != nil {
			t.Fatal(err)
		}
		startProxy(t, envoy, shadowDir, proxyCerts, shadow, admin, false)
		c := dialAs("server", shadow)
		pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_, err := c.WorkflowService().PollWorkflowTaskQueue(pollCtx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: ns, TaskQueue: &taskqueue.TaskQueue{Name: "proxy-probe"},
		})
		if serviceerror.ToStatus(err).Code() == codes.PermissionDenied {
			t.Errorf("the server's poll with enforce off: %v, want it to reach Temporal", err)
		}
		resp, err := http.Get("http://" + admin + "/stats?filter=rbac.shadow_denied")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		stats, _ := io.ReadAll(resp.Body)
		if !regexp.MustCompile(`http\.temporal\.rbac\.shadow_denied: [1-9]`).Match(stats) {
			t.Errorf("envoy's stats = %q, want the poll counted as a shadow denial", stats)
		}
	})

	t.Run("a renewed certificate is served without a restart", func(t *testing.T) {
		cert := certs["server"]
		serves := func(want tls.Certificate) bool {
			conn, err := tls.Dial("tcp", addr, tlsFor(&cert))
			if err != nil {
				return false
			}
			defer conn.Close()
			return bytes.Equal(conn.ConnectionState().PeerCertificates[0].Raw, want.Leaf.Raw)
		}
		if !serves(first) {
			t.Fatal("the proxy doesn't serve its first certificate")
		}
		renewed := ca.issue(t, []string{proxyName}, "")
		ca.writeSecret(t, proxyCerts, "b", renewed)
		waitFor(t, 30*time.Second, "the proxy to serve the renewed certificate", func() bool { return serves(renewed) })
	})
}

// startProxy renders the chart's proxy, moves its paths into dir and its ports to addr and
// admin, and runs Envoy until the test ends.
func startProxy(t *testing.T, envoy, dir, certs, addr, admin string, enforce bool) {
	t.Helper()
	out, err := exec.Command("helm", "template", "kw", filepath.Join("..", "..", "charts", "kagent-workflows"),
		"--namespace", "kagent-workflows", "-s", "templates/temporal-proxy.yaml",
		"--set", "temporal.proxy.enabled=true,temporal.tls.certManager.issuerRef.name=ca",
		"--set", "temporal.proxy.enforce="+strconv.FormatBool(enforce),
		// Envoy may resolve localhost to ::1, where the dev server doesn't listen.
		"--set", "temporal.address="+strings.Replace(temporalAddr, "localhost", "127.0.0.1", 1),
		"--set", "responseSigning.publicKeys={k}").Output()
	if err != nil {
		t.Fatalf("helm template: %v", err)
	}
	var config corev1.ConfigMap
	for doc := range strings.SplitSeq(string(out), "\n---\n") {
		if err := yaml.Unmarshal([]byte(doc), &config); err == nil && config.Kind == "ConfigMap" {
			break
		}
	}
	if len(config.Data) == 0 {
		t.Fatalf("the chart rendered no proxy ConfigMap:\n%s", out)
	}
	_, adminPort, _ := net.SplitHostPort(admin)
	_, port, _ := net.SplitHostPort(addr)
	moves := map[string]string{
		"/etc/envoy/":         filepath.Join(dir, "envoy") + "/",
		"/etc/temporal-proxy": certs,
		"port_value: 8443":    "port_value: " + port,
		"port_value: 9901":    "port_value: " + adminPort,
		"address: 0.0.0.0":    "address: 127.0.0.1",
	}
	all := strings.Join(slices.Collect(maps.Values(config.Data)), "")
	for from := range moves {
		if !strings.Contains(all, from) {
			t.Fatalf("the proxy's config no longer has %q, so the test can't run it:\n%s", from, all)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, "envoy"), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, data := range config.Data {
		for from, to := range moves {
			data = strings.ReplaceAll(data, from, to)
		}
		if err := os.WriteFile(filepath.Join(dir, "envoy", name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	var log bytes.Buffer
	cmd := exec.Command(envoy, "-c", filepath.Join(dir, "envoy", "envoy.yaml"), "--disable-hot-restart", "--log-level", "warn")
	cmd.Stdout, cmd.Stderr = &log, &log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if t.Failed() {
			t.Logf("envoy's log:\n%s", log.String())
		}
	})
	waitFor(t, 30*time.Second, "envoy to listen", func() bool {
		conn, err := net.Dial("tcp", addr)
		if err == nil {
			conn.Close()
		}
		return err == nil
	})
}

func freePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func completedWorkflowTasks(t *testing.T, ctx context.Context, c client.Client, id string) int {
	t.Helper()
	n := 0
	for iter := c.GetWorkflowHistory(ctx, id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT); iter.HasNext(); {
		e, err := iter.Next()
		if err != nil {
			t.Fatal(err)
		}
		if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			n++
		}
	}
	return n
}

// testCA issues certificates the way the chart's cert-manager Issuer would.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
}

func newCA(t *testing.T) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &testCA{cert: cert, key: key, pool: pool}
}

// issue signs a certificate for client and server auth with the DNS names and URI SAN given.
func (ca *testCA) issue(t *testing.T, dns []string, uri string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, _ := rand.Int(rand.Reader, big.NewInt(1<<62))
	tmpl := &x509.Certificate{
		SerialNumber: serial, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		DNSNames: dns, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
	}
	if uri != "" {
		u, err := url.Parse(uri)
		if err != nil {
			t.Fatal(err)
		}
		tmpl.URIs = []*url.URL{u}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, _ := x509.ParseCertificate(der)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

// writeSecret writes cert as a mounted Secret with tls.crt, tls.key and ca.crt, the way the
// kubelet does: into a new directory named version, then one rename of the ..data link.
func (ca *testCA) writeSecret(t *testing.T, dir, version string, cert tls.Certificate) {
	t.Helper()
	keyDER, err := x509.MarshalECPrivateKey(cert.PrivateKey.(*ecdsa.PrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	files := map[string][]byte{
		"tls.crt": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}),
		"tls.key": pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
		"ca.crt":  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw}),
	}
	data := filepath.Join(dir, ".."+version)
	if err := os.MkdirAll(data, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, b := range files {
		if err := os.WriteFile(filepath.Join(data, name), b, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join("..data", name), filepath.Join(dir, name)); err != nil && !os.IsExist(err) {
			t.Fatal(err)
		}
	}
	tmp := filepath.Join(dir, "..data_tmp")
	if err := os.Symlink(".."+version, tmp); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(dir, "..data")); err != nil {
		t.Fatal(err)
	}
}
