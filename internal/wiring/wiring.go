// Package wiring connects the parts of kworkflow the same way for the binary and for the tests that run all of
// them in one process.
package wiring

import (
	"crypto/ed25519"
	"log/slog"
	"net/http"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/internal/chat/intake"
	"github.com/kworkflow-dev/kworkflow/internal/chat/thread"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/gateway"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// Server is what the server role runs. The caller says who may sign in, on Gateway and Inbox, before Routes.
type Server struct {
	Gateway *gateway.Gateway
	Inbox   *inbox.Inbox

	intake *intake.Handler
}

// NewServer returns a server whose chat threads run on queue, and that signs each response with key.
func NewServer(tc client.Client, queue string, kube ctrlclient.Client, key ed25519.PrivateKey, logger *slog.Logger) *Server {
	grants := &inbox.Impersonators{Kube: kube}
	ib := &inbox.Inbox{Temporal: tc, SigningKey: key, Logger: logger, Impersonation: grants, Workflows: kube,
		Conversations: &inbox.Conversations{Temporal: tc, Agents: kube, Access: grants}}
	return &Server{
		Gateway: &gateway.Gateway{Kube: kube, Temporal: tc, Logger: logger, Maps: ib.Maps},
		Inbox:   ib,
		intake:  &intake.Handler{Callers: ib, Grants: grants, Threads: thread.Threads{Client: tc, Queue: queue}, Logger: logger},
	}
}

// Routes adds the server's endpoints to mux.
func (s *Server) Routes(mux *http.ServeMux) {
	s.Gateway.Routes(mux)
	s.Inbox.Routes(mux)
	s.intake.Routes(mux)
}

// Register has w run the engine, and chat threads unless threads is nil. Runs ask for a thread only when w runs
// threads (TestAWorkerRunsChatThreadsOnlyWithABridge).
func Register(w worker.Registry, activities *engine.Activities, keys engine.ResponseKeys, threads *thread.Activities) {
	activities.ChatThreads = threads != nil
	engine.Register(w, activities, keys)
	if threads != nil {
		thread.Register(w, threads)
	}
}
