package authoring

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/modelcontextprotocol/go-sdk/auth"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/kagent/apiv1"
)

// Audience is the actor JWT audience this server accepts. The RemoteMCPServer that points
// agents here names it in actorJwt.audiences, beside kagent-agent-info.
const Audience = "kworkflow-authoring"

// runtimeAudience is kagent's internal audience. A token that carries it is not for us.
const runtimeAudience = "kagent-runtime"

// Tokens maps bearer tokens to agent names. It stands in for the actor JWT where there is no
// Substrate, in development and the e2e tests.
type Tokens map[string]string

// LoadTokens reads a JSON tokens file. Every name must be a valid label value.
func LoadTokens(path string) (Tokens, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var tokens Tokens
	if err := json.Unmarshal(data, &tokens); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	for _, agent := range tokens {
		if errs := validation.IsValidLabelValue(agent); len(errs) > 0 {
			return nil, fmt.Errorf("%s: agent name %q: %s", path, agent, strings.Join(errs, "; "))
		}
	}
	return tokens, nil
}

// Verify is an auth.TokenVerifier that names the agent in UserID.
func (t Tokens) Verify(_ context.Context, token string, _ *http.Request) (*auth.TokenInfo, error) {
	var secrets [][]byte
	var agents []string
	for secret, agent := range t {
		secrets, agents = append(secrets, []byte(secret)), append(agents, agent)
	}
	i := httpx.Match([]byte(token), secrets)
	if i < 0 {
		return nil, auth.ErrInvalidToken
	}
	return &auth.TokenInfo{UserID: agents[i]}, nil
}

// ActorJWT identifies the agent behind a Substrate actor JWT. The gateway mints the token
// for the agent's session. This package relies on kagent not handing it to the agent's
// runtime, which no test here can check.
// The token names a session, and kagent's identity service names the Agent behind it.
type ActorJWT struct {
	verifier  *oidc.IDTokenVerifier
	kagent    *grpc.ClientConn
	namespace string
}

// NewActorJWT reads the issuer's OIDC discovery document, trusting caFile, and dials
// kagent's gRPC address. Only agents in namespace are accepted.
func NewActorJWT(ctx context.Context, issuer, caFile, kagentAddr, namespace string) (*ActorJWT, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("%s holds no certificates", caFile)
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	// The provider keeps this context for its key refreshes, so it carries the CA.
	ctx = oidc.ClientContext(ctx, &http.Client{Transport: transport})
	provider, err := oidc.NewProvider(ctx, issuer)
	if err != nil {
		return nil, fmt.Errorf("actor JWT issuer: %w", err)
	}
	conn, err := grpc.NewClient(kagentAddr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
	if err != nil {
		return nil, fmt.Errorf("kagent gRPC: %w", err)
	}
	return &ActorJWT{
		verifier:  provider.VerifierContext(ctx, &oidc.Config{ClientID: Audience, SupportedSigningAlgs: []string{oidc.ES256, oidc.ES384, oidc.RS256, oidc.RS384, oidc.RS512}}),
		kagent:    conn,
		namespace: namespace,
	}, nil
}

// Verify is an auth.TokenVerifier. It checks the signature, issuer, expiry and our audience,
// then asks kagent which Agent the token's session runs. Only an auth.ErrInvalidToken is the
// token's fault (TestAnIssuerOutageIsNotABadToken).
func (a *ActorJWT) Verify(ctx context.Context, token string, _ *http.Request) (*auth.TokenInfo, error) {
	id, err := a.verifier.Verify(ctx, token)
	if httpx.IssuerDown(err) {
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %v", auth.ErrInvalidToken, err)
	}
	if slices.Contains(id.Audience, runtimeAudience) {
		return nil, fmt.Errorf("%w: token carries the %s audience", auth.ErrInvalidToken, runtimeAudience)
	}
	var resp apiv1.ResolveAgentIdentityResponse
	callCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	if err := a.kagent.Invoke(callCtx, "/kagent.api.v1.AgentIdentityService/ResolveAgentIdentity", &apiv1.ResolveAgentIdentityRequest{}, &resp); err != nil {
		switch status.Code(err) {
		case codes.Unauthenticated, codes.PermissionDenied, codes.NotFound, codes.InvalidArgument, codes.FailedPrecondition:
			return nil, fmt.Errorf("%w: kagent did not resolve the agent: %v", auth.ErrInvalidToken, err)
		}
		return nil, fmt.Errorf("ask kagent for the agent: %w", err)
	}
	agent := resp.GetAgent()
	if agent.GetName() == "" || agent.GetNamespace() != a.namespace {
		return nil, fmt.Errorf("%w: agent %s/%s is outside %s", auth.ErrInvalidToken, agent.GetNamespace(), agent.GetName(), a.namespace)
	}
	if errs := validation.IsValidLabelValue(agent.GetName()); len(errs) > 0 {
		return nil, fmt.Errorf("%w: agent name %q: %s", auth.ErrInvalidToken, agent.GetName(), strings.Join(errs, "; "))
	}
	return &auth.TokenInfo{UserID: agent.GetName(), Expiration: id.Expiry}, nil
}

// Close releases the kagent connection.
func (a *ActorJWT) Close() error { return a.kagent.Close() }
