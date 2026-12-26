package authoring

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"time"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/sdk/converter"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

var errNoAgent = errors.New("no authenticated agent")

var calls, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_authoring_calls_total", metric.WithDescription("Authoring tool calls by outcome."))

// Server serves the authoring tools to agents in one mode. land and landTool are that mode's
// only landing tools, applyWorkflow and applyTool or proposeWorkflow and proposeTool, as
// TestEachModeOffersOnlyItsLandingTool shows.
type Server struct {
	// DataConverter reads who started a run. It should be the Temporal client's: with any other,
	// an agent reads no encrypted run it started. Nil means Temporal's default.
	DataConverter converter.DataConverter
	namespace     string
	idleBudget    time.Duration
	// toolHosts are the hosts an authored tool may reach.
	toolHosts []string
	mode      mode
	runs      engine.RunClient
	// starter starts runs and sends them messages for the run tools. It is nil in GitOps
	// mode, which has no Kubernetes client, and then the server offers neither tool
	// (TestEachModeOffersOnlyItsLandingTool).
	starter  *inbox.Inbox
	land     *mcp.Tool
	landTool *mcp.Tool
	logger   *slog.Logger
}

// NewDirect returns a server that applies bundles to the cluster and gates each tool behind
// an approval by policy. It gates each trigger the same way, unless auto is set.
func NewDirect(kube client.Client, temporal Approvals, namespace string, policy ir.Policy, auto *AutoApprove, toolHosts []string, idleBudget time.Duration, logger *slog.Logger) *Server {
	land := &mcp.Tool{Name: "applyWorkflow", Description: "Compile and apply a Workflow and its WorkflowTrigger under your name. The trigger starts suspended until a person approves it in the inbox."}
	if auto != nil {
		land.Description = "Compile and apply a Workflow and its WorkflowTrigger under your name. The trigger goes live at once, with no approval."
	}
	return &Server{
		namespace:  namespace,
		idleBudget: idleBudget,
		toolHosts:  toolHosts,
		mode:       &directApply{kube: kube, temporal: temporal, namespace: namespace, policy: policy, auto: auto, logger: logger},
		runs:       temporal,
		starter:    &inbox.Inbox{Temporal: temporal, Workflows: kube, SessionIdleBudget: idleBudget, Logger: logger},
		land:       land,
		landTool:   &mcp.Tool{Name: "applyTool", Description: "Ask for a RemoteMCPServer under your name. It is created only once a person approves it in the inbox."},
		logger:     logger,
	}
}

type yamlInput struct {
	YAML string `json:"yaml" jsonschema:"One Workflow and one WorkflowTrigger with the same name, as YAML documents"`
}

type nameInput struct {
	Name string `json:"name" jsonschema:"The name the Workflow and WorkflowTrigger share"`
}

type toolInput struct {
	YAML string `json:"yaml" jsonschema:"One RemoteMCPServer in api.kagent.dev/v1alpha3, as a YAML document"`
}

type toolNameInput struct {
	Name string `json:"name" jsonschema:"The RemoteMCPServer's name"`
}

// Mine is what listMine returns.
type Mine struct {
	// Items are the watches.
	Items []Receipt `json:"items"`
	Tools []Receipt `json:"tools"`
}

// Handler serves the tools over streamable HTTP, behind bearer authentication.
func (s *Server) Handler(verify auth.TokenVerifier) http.Handler {
	srv := mcp.NewServer(&mcp.Implementation{Name: "kworkflow-authoring"}, nil)
	mcp.AddTool(srv, &mcp.Tool{Name: "compileWorkflow", Description: "Compile a Workflow and its WorkflowTrigger without applying them. Returns the digest, or the errors to fix."}, tool(s, "compileWorkflow", s.compile))
	mcp.AddTool(srv, s.land, tool(s, s.land.Name, s.submit))
	mcp.AddTool(srv, &mcp.Tool{Name: "listMine", Description: "List the workflows and tools you authored and where each one stands."}, tool(s, "listMine", s.listMine))
	mcp.AddTool(srv, &mcp.Tool{Name: "listRuns", Description: "List the latest runs of a workflow you authored or may start: when each started and ended, its status, and for a failed run the step that failed and why. If incomplete is true, you may have started runs that the list leaves out, whatever its length. A run started a moment ago may not show yet. It shows no step's input or output."}, tool(s, "listRuns", s.listRuns))
	mcp.AddTool(srv, &mcp.Tool{Name: "runStatus", Description: "Read where one run of a workflow you authored or may start stands: which of its steps or stages are done, which one runs and which are left, what the workflow says each step does, how its approvals ended, how many messages no agent step has read, and its open human tasks while it runs, or for a failed run the step that failed and why. It shows no step's input or output. A person answers the human tasks in the inbox."}, tool(s, "runStatus", s.runStatus))
	if s.starter != nil {
		mcp.AddTool(srv, &mcp.Tool{Name: "startRun", Description: "Start a run of a workflow whose allowedStarters.agents names you. Returns the run's ID. Pass it to runStatus to follow the run, and to sendToRun to message it. Give an id of your own so a retry is safe. A second call with the same id returns the first run and starts nothing, while Temporal still keeps that run. When the answer has alreadyOpen, nothing started, because a run about the same thing is open. Without an id in that answer, someone else started the run, and you can't follow or message it."}, tool(s, "startRun", s.startRun))
		mcp.AddTool(srv, &mcp.Tool{Name: "sendToRun", Description: "Send a message to an open run you started. The agent that works on it reads the message when it finishes its turn, or the next agent step does. Give an id of your own so a retry is safe. A second call with the same id sends nothing new. A run takes at most 200 messages of up to 4 KiB each, and refuses one while 50 messages or 32 KiB wait for an agent."}, tool(s, "sendToRun", s.sendToRun))
	}
	mcp.AddTool(srv, &mcp.Tool{Name: "deleteWorkflow", Description: "Delete a Workflow and WorkflowTrigger you authored. The receipt says whether they are gone or a pull request deletes them."}, tool(s, "deleteWorkflow", s.remove))
	mcp.AddTool(srv, s.landTool, tool(s, s.landTool.Name, s.submitTool))
	mcp.AddTool(srv, &mcp.Tool{Name: "deleteTool", Description: "Delete a RemoteMCPServer you authored, or withdraw your request for one. The receipt says whether it is gone or a pull request deletes it."}, tool(s, "deleteTool", s.removeTool))
	h := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, &mcp.StreamableHTTPOptions{Stateless: true})
	return s.authenticated(verify, h)
}

// authenticated passes h the requests whose token verify accepts. It logs and counts the others,
// and their senders learn only whether to retry (TestACallerLearnsNothingAboutARefusal). The SDK
// would answer an outage with a 500, so it only hands h what verify said.
func (s *Server) authenticated(verify auth.TokenVerifier, h http.Handler) http.Handler {
	count := func(ctx context.Context, n int64, outcome string) {
		calls.Add(ctx, n, metric.WithAttributes(attribute.String("tool", ""), attribute.String("outcome", outcome)))
	}
	count(context.Background(), 0, "refused") // so that increase() sees the first of each
	count(context.Background(), 0, "unavailable")
	var lines httpx.Lines
	return httpx.Handler(s.logger, func(w http.ResponseWriter, r *http.Request) error {
		ctx, token := r.Context(), httpx.BearerToken(r.Header)
		reason := "invalid token"
		if token == "" {
			reason = "no bearer token"
		}
		info, err := verify(ctx, token, r)
		switch {
		case err == nil:
			next := auth.RequireBearerToken(func(context.Context, string, *http.Request) (*auth.TokenInfo, error) { return info, nil },
				&auth.RequireBearerTokenOptions{AllowMissingExpiration: true})
			next(h).ServeHTTP(w, r)
			return nil
		case errors.Is(err, auth.ErrInvalidToken):
			count(ctx, 1, "refused")
			lines.Do(reason, func() { s.logger.WarnContext(ctx, "caller refused", "reason", reason, "error", err) })
			if token != "" {
				w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
			}
			return httpx.Error(http.StatusUnauthorized, reason)
		case errors.Is(ctx.Err(), context.Canceled):
			return httpx.ErrUnavailable // the caller hung up
		}
		count(ctx, 1, "unavailable")
		lines.Do("unavailable", func() { s.logger.ErrorContext(ctx, "caller not identified", "error", err) })
		trace.SpanFromContext(ctx).RecordError(err)
		return httpx.ErrUnavailable
	})
}

// tool adapts a handler that needs the caller's name. The name comes from the verified
// token, and a call without one is refused, as TestACallThatNamesNoAgentIsRefused shows. A
// returned error reaches the agent as a tool error.
func tool[In, Out any](s *Server, name string, f func(context.Context, string, In) (Out, error)) mcp.ToolHandlerFor[In, Out] {
	return func(ctx context.Context, req *mcp.CallToolRequest, in In) (*mcp.CallToolResult, Out, error) {
		var zero Out
		if req.Extra == nil || req.Extra.TokenInfo == nil || req.Extra.TokenInfo.UserID == "" {
			return nil, zero, errNoAgent
		}
		agent := req.Extra.TokenInfo.UserID
		ctx, span := otel.Tracer("github.com/kworkflow-dev/kworkflow/internal/authoring").Start(ctx, "tools/call "+name, trace.WithAttributes(
			attribute.String("gen_ai.tool.name", name), attribute.String("kworkflow.agent.namespace", s.namespace), attribute.String("kworkflow.agent.name", agent)))
		defer span.End()
		var out Out
		err := httpx.Recover(ctx, s.logger, func() (err error) {
			out, err = f(ctx, agent, in)
			return err
		})
		outcome := "ok"
		if err != nil {
			outcome = "error"
			span.SetStatus(codes.Error, err.Error())
			s.logger.WarnContext(ctx, "tool call failed", "tool", name, "agent", agent, "error", err)
			if errors.Is(err, httpx.ErrPanic) {
				err = httpx.ErrUnavailable
			}
		}
		calls.Add(ctx, 1, metric.WithAttributes(attribute.String("tool", name), attribute.String("outcome", outcome)))
		return nil, out, err
	}
}

func (s *Server) compile(ctx context.Context, agent string, in yamlInput) (Receipt, error) {
	b, err := Parse(in.YAML, agent, s.namespace, s.idleBudget)
	if err != nil {
		return Receipt{}, err
	}
	if err := s.mode.Check(ctx, &b); err != nil {
		return Receipt{}, err
	}
	return Receipt{Name: b.Name, Digest: b.Digest}, nil
}

func (s *Server) submit(ctx context.Context, agent string, in yamlInput) (Receipt, error) {
	b, err := Parse(in.YAML, agent, s.namespace, s.idleBudget)
	if err != nil {
		return Receipt{}, err
	}
	return s.mode.Submit(ctx, agent, b)
}

func (s *Server) remove(ctx context.Context, agent string, in nameInput) (Receipt, error) {
	if err := checkName(in.Name); err != nil {
		return Receipt{}, err
	}
	return s.mode.Delete(ctx, agent, in.Name)
}

func (s *Server) listMine(ctx context.Context, agent string, _ struct{}) (Mine, error) {
	return s.mode.List(ctx, agent)
}

func (s *Server) submitTool(ctx context.Context, agent string, in toolInput) (Receipt, error) {
	t, err := ParseTool(in.YAML, agent, s.namespace, s.toolHosts)
	if err != nil {
		return Receipt{}, err
	}
	return s.mode.SubmitTool(ctx, agent, t)
}

func (s *Server) removeTool(ctx context.Context, agent string, in toolNameInput) (Receipt, error) {
	if err := checkName(in.Name); err != nil {
		return Receipt{}, err
	}
	return s.mode.DeleteTool(ctx, agent, in.Name)
}

// item returns the receipt for name, adding an empty one.
func item(items map[string]*Receipt, name string) *Receipt {
	if items[name] == nil {
		items[name] = &Receipt{Name: name}
	}
	return items[name]
}

func sorted(items map[string]*Receipt) []Receipt {
	list := []Receipt{}
	for _, name := range slices.Sorted(maps.Keys(items)) {
		list = append(list, *items[name])
	}
	return list
}
