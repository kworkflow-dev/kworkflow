package authoring

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/go-github/v93/github"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	oteltrace "go.opentelemetry.io/otel/trace"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// GitHub is the repository GitOps mode proposes changes to.
type GitHub struct {
	// API is the REST API's base URL, https://api.github.com/ for github.com.
	API string
	// TokenFile holds the token. It is read on every request, so a rotated token takes
	// effect without a restart.
	TokenFile   string
	Owner, Repo string
	// Branch is the branch pull requests target, which the cluster syncs from.
	Branch string
	// Dir is the directory in the repository that holds one file per watch, and tools/ under
	// it one file per tool.
	Dir string
}

// NewGitOps returns a server that proposes bundles as pull requests on repo. It holds no
// cluster credential: the pull request's review is the gate, and git is the record.
func NewGitOps(repo GitHub, runs engine.RunClient, namespace string, toolHosts []string, idleBudget time.Duration, logger *slog.Logger) (*Server, error) {
	api, err := url.Parse(repo.API)
	if err != nil {
		return nil, fmt.Errorf("GitHub API URL: %w", err)
	}
	auth := tokenFile{path: repo.TokenFile, host: api.Host}
	gh, err := github.NewClient(github.WithURLs(&repo.API, nil), github.WithTransport(lookupTransport{plain: auth, traced: otelhttp.NewTransport(auth, otelhttp.WithPropagators(propagation.NewCompositeTextMapPropagator()))}))
	if err != nil {
		return nil, err
	}
	return &Server{
		namespace:  namespace,
		idleBudget: idleBudget,
		toolHosts:  toolHosts,
		mode:       newGitOps(gh, repo, idleBudget, logger),
		runs:       runs,
		land:       &mcp.Tool{Name: "proposeWorkflow", Description: "Compile a Workflow and its WorkflowTrigger and open a pull request that adds them under your name. They run once a person merges it."},
		landTool:   &mcp.Tool{Name: "proposeTool", Description: "Open a pull request that adds a RemoteMCPServer under your name. It exists once a person merges it."},
		logger:     logger,
	}, nil
}

// lookupKey marks a context whose request looks for a file that may not exist.
type lookupKey struct{}

// lookup marks ctx so that lookupTransport doesn't call a 404 an error.
func lookup(ctx context.Context) context.Context { return context.WithValue(ctx, lookupKey{}, true) }

// lookupTransport traces each request as a client span. otelhttp marks every 404 an error,
// but a lookup that finds nothing succeeds for the tool, so a request from lookup gets a span
// that has error status for a failed round trip and for a 4xx other than 404 or a 5xx. The
// span ends when the response headers arrive, so a body that is cut off shows only on the
// tool's span. It names the host and path and never the full URL, which can hold a token
// after a redirect.
type lookupTransport struct{ plain, traced http.RoundTripper }

func (t lookupTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Context().Value(lookupKey{}) == nil {
		return t.traced.RoundTrip(r)
	}
	ctx, span := otel.Tracer("github.com/kworkflow-dev/kworkflow/internal/authoring").Start(r.Context(), r.Method, oteltrace.WithSpanKind(oteltrace.SpanKindClient),
		oteltrace.WithAttributes(attribute.String("http.request.method", r.Method),
			attribute.String("server.address", r.URL.Hostname()), attribute.String("url.path", r.URL.Path)))
	defer span.End()
	res, err := t.plain.RoundTrip(r.WithContext(ctx))
	switch {
	case err != nil:
		span.SetStatus(codes.Error, err.Error())
	default:
		span.SetAttributes(attribute.Int("http.response.status_code", res.StatusCode))
		if res.StatusCode >= 400 && res.StatusCode != http.StatusNotFound {
			span.SetStatus(codes.Error, res.Status)
		}
	}
	return res, err
}

// tokenFile authenticates each request to host with the token in path, read afresh.
type tokenFile struct{ path, host string }

func (t tokenFile) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Host != t.host {
		return http.DefaultTransport.RoundTrip(r)
	}
	token, err := os.ReadFile(t.path)
	if err != nil {
		if r.Body != nil {
			r.Body.Close()
		}
		return nil, fmt.Errorf("read the GitHub token: %w", err)
	}
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	return http.DefaultTransport.RoundTrip(r)
}

// gitOps keeps each declaration in one file on a shelf, so a name taken in the namespace is
// a path taken in the repository.
type gitOps struct {
	gh             *github.Client
	repo           GitHub
	watches, tools shelf
	logger         *slog.Logger
	mu             sync.Mutex
	cache          map[string]cachedFile
}

// cachedFile is what a list caches for one file path, checked against the
// tree's blob SHA. It holds only the decoded author and digest, not the
// file content, so a cache hit skips the fetch entirely.
type cachedFile struct {
	sha, author, digest string
}

// errUndecodable marks a read whose GetContent failed, so List can skip and
// log that file alone instead of failing the whole list.
var errUndecodable = errors.New("undecodable file")

// shelf is where one kind of declaration lives: the file <dir>/<name>.yaml, and an agent's
// pending change to it on the branch <prefix>/<agent>/<name>, so proposing again updates
// the same pull request.
type shelf struct {
	noun, dir, prefix string
	// read returns the agent that a file's objects all name in their label, or "" when they
	// don't agree or the file is not this kind, and a watch's digest.
	read func(content string) (author, digest string)
}

func (s shelf) path(name string) string { return path.Join(s.dir, name+".yaml") }

func (s shelf) branch(agent, name string) string { return s.prefix + "/" + agent + "/" + name }

func newGitOps(gh *github.Client, repo GitHub, idleBudget time.Duration, logger *slog.Logger) *gitOps {
	// The branch prefixes keep the names earlier releases used, so their open pull requests
	// are still found (TestGitOpsMode and TestGitOpsModeTools).
	return &gitOps{gh: gh, repo: repo, logger: logger, cache: map[string]cachedFile{},
		watches: shelf{noun: "watch", dir: repo.Dir, prefix: "kagent-workflows", read: func(content string) (string, string) {
			wf, trig, err := decode(content)
			if err != nil || wf.Labels[AuthoredBy] != trig.Labels[AuthoredBy] {
				return "", ""
			}
			// Compile first, because the schema check is slow on a file with many errors (#131).
			def, err := compiler.Compile(wf, idleBudget)
			if err != nil || workflowSchema.validate(wf) != nil {
				return wf.Labels[AuthoredBy], ""
			}
			return wf.Labels[AuthoredBy], def.Digest
		}},
		// A subdirectory and a branch prefix of their own, so a watch and a tool of one name
		// are different files (TestGitOpsModeTools).
		tools: shelf{noun: "tool", dir: path.Join(repo.Dir, "tools"), prefix: "kagent-workflows-tools", read: func(content string) (string, string) {
			var t Tool
			if yaml.Unmarshal([]byte(content), &t) != nil || t.GroupVersionKind() != toolGVK {
				return "", ""
			}
			return t.Labels[AuthoredBy], ""
		}},
	}
}

// Check refuses the name kustomization, whose file would replace the kustomization.yaml Flux
// generates for the directory. It adds nothing else to the compiler: this mode has no cluster
// to dry-run against, so the API server's schema and admission policy answer when the
// cluster applies the merge.
func (g *gitOps) Check(_ context.Context, b *Bundle) error {
	return checkFileName(b.Name)
}

func checkFileName(name string) error {
	if name == "kustomization" {
		return fmt.Errorf("name %q: its file would be the directory's kustomization.yaml", name)
	}
	return nil
}

// Submit proposes the watch's file. The pull request's review is the gate, so a merged
// trigger runs.
func (g *gitOps) Submit(ctx context.Context, agent string, b Bundle) (Receipt, error) {
	b.Trigger.Spec.Suspend = false
	content, err := render(&b.Workflow, &b.Trigger)
	if err != nil {
		return Receipt{}, err
	}
	return g.submit(ctx, g.watches, agent, b.Name, b.Digest, content)
}

// SubmitTool proposes the tool's file. The pull request's review is the gate.
func (g *gitOps) SubmitTool(ctx context.Context, agent string, t Tool) (Receipt, error) {
	obj, err := t.object()
	if err != nil {
		return Receipt{}, err
	}
	content, err := render(obj)
	if err != nil {
		return Receipt{}, err
	}
	return g.submit(ctx, g.tools, agent, t.Name, "", content)
}

// submit refuses a file another author holds, returns merged for an unchanged one and closes
// the agent's open pull request for it, and otherwise proposes the file.
func (g *gitOps) submit(ctx context.Context, s shelf, agent, name, digest, content string) (Receipt, error) {
	if err := checkFileName(name); err != nil {
		return Receipt{}, err
	}
	base, err := g.head(ctx)
	if err != nil {
		return Receipt{}, err
	}
	f, err := g.read(ctx, s, name, base)
	if err != nil {
		return Receipt{}, err
	}
	if f != nil && f.author != agent {
		return Receipt{}, fmt.Errorf("%s: %w", s.path(name), ErrNotYours)
	}
	if f != nil && f.content == content {
		pr, err := g.withdraw(ctx, s, agent, name)
		if err != nil {
			return Receipt{}, err
		}
		r := Receipt{Name: name, Digest: digest, State: StateMerged, Detail: "unchanged"}
		if pr != nil {
			r.Detail, r.PullRequest = "unchanged, so your open pull request for it is closed", pr.GetHTMLURL()
		}
		return r, nil
	}
	verb := "Add"
	if f != nil {
		verb = "Update"
	}
	prURL, err := g.propose(ctx, s, agent, name, verb, base, &content)
	if err != nil {
		return Receipt{}, err
	}
	return Receipt{Name: name, Digest: digest, State: StateProposed, PullRequest: prURL, Detail: "it lands once a person merges the pull request"}, nil
}

func (g *gitOps) Delete(ctx context.Context, agent, name string) (Receipt, error) {
	return g.remove(ctx, g.watches, agent, name)
}

func (g *gitOps) DeleteTool(ctx context.Context, agent, name string) (Receipt, error) {
	return g.remove(ctx, g.tools, agent, name)
}

// remove proposes removing the agent's file. With nothing merged, it withdraws the agent's
// open proposal instead.
func (g *gitOps) remove(ctx context.Context, s shelf, agent, name string) (Receipt, error) {
	base, err := g.head(ctx)
	if err != nil {
		return Receipt{}, err
	}
	f, err := g.read(ctx, s, name, base)
	if err != nil {
		return Receipt{}, err
	}
	if f == nil {
		pr, err := g.withdraw(ctx, s, agent, name)
		if err != nil {
			return Receipt{}, err
		}
		if pr == nil {
			return Receipt{}, notYours(name)
		}
		return Receipt{Name: name, State: StateDeleted, PullRequest: pr.GetHTMLURL(), Detail: "closed the pull request that proposed it"}, nil
	}
	if f.author != agent {
		return Receipt{}, notYours(name)
	}
	prURL, err := g.propose(ctx, s, agent, name, "Delete", base, nil)
	if err != nil {
		return Receipt{}, err
	}
	return Receipt{Name: name, State: StateProposed, PullRequest: prURL, Detail: "it is removed once a person merges the pull request"}, nil
}

// List reports the agent's watches and tools.
func (g *gitOps) List(ctx context.Context, agent string) (Mine, error) {
	var pulls []*github.PullRequest
	opts := &github.PullRequestListOptions{State: "open", Base: g.repo.Branch, PerPage: 100}
	for {
		page, resp, err := g.gh.PullRequests.List(ctx, g.repo.Owner, g.repo.Repo, opts)
		if err != nil {
			return Mine{}, err
		}
		pulls = append(pulls, page...)
		if resp.NextPage == 0 {
			break
		}
		opts.Page = resp.NextPage
	}
	ref, _, err := g.gh.Git.GetRef(ctx, g.repo.Owner, g.repo.Repo, "heads/"+g.repo.Branch)
	if err != nil {
		return Mine{}, err
	}
	head := ref.GetObject().GetSHA()
	commit, _, err := g.gh.Git.GetCommit(ctx, g.repo.Owner, g.repo.Repo, head)
	if err != nil {
		return Mine{}, err
	}
	shelves := []shelf{g.watches, g.tools}
	entriesByShelf, err := g.shelfEntries(ctx, commit.GetTree().GetSHA(), shelves)
	if err != nil {
		return Mine{}, err
	}
	var mine Mine
	for i, s := range shelves {
		items, err := g.list(ctx, s, agent, pulls, entriesByShelf[i], head)
		if err != nil {
			return Mine{}, err
		}
		if i == 0 {
			mine.Items = items
		} else {
			mine.Tools = items
		}
	}
	return mine, nil
}

// shelfEntries walks from the root tree down each shelf's directory, fetching
// each tree once and sharing prefixes between shelves. A missing level means
// that shelf is empty.
func (g *gitOps) shelfEntries(ctx context.Context, rootSHA string, shelves []shelf) ([][]*github.TreeEntry, error) {
	prefixes := map[string]bool{"": true}
	for _, s := range shelves {
		for dir := s.dir; dir != "" && dir != "."; {
			prefixes[dir] = true
			dir = path.Dir(dir)
			if dir == "." {
				dir = ""
			}
		}
	}
	ordered := make([]string, 0, len(prefixes))
	for p := range prefixes {
		ordered = append(ordered, p)
	}
	sort.Slice(ordered, func(i, j int) bool {
		di, dj := strings.Count(ordered[i], "/"), strings.Count(ordered[j], "/")
		if di != dj {
			return di < dj
		}
		return ordered[i] < ordered[j]
	})
	fetched := map[string][]*github.TreeEntry{}
	fetch := func(sha string) ([]*github.TreeEntry, error) {
		if entries, ok := fetched[sha]; ok {
			return entries, nil
		}
		tree, _, err := g.gh.Git.GetTree(ctx, g.repo.Owner, g.repo.Repo, sha, false)
		if err != nil {
			return nil, err
		}
		fetched[sha] = tree.Entries
		return tree.Entries, nil
	}
	resolved := map[string]string{"": rootSHA}
	missing := map[string]bool{}
	for _, prefix := range ordered {
		if prefix == "" {
			continue
		}
		parent := path.Dir(prefix)
		if parent == "." {
			parent = ""
		}
		if missing[parent] {
			missing[prefix] = true
			continue
		}
		entries, err := fetch(resolved[parent])
		if err != nil {
			return nil, err
		}
		base := path.Base(prefix)
		found := false
		for _, e := range entries {
			if path.Base(e.GetPath()) == base && e.GetType() == "tree" {
				resolved[prefix] = e.GetSHA()
				found = true
				break
			}
		}
		if !found {
			missing[prefix] = true
		}
	}
	out := make([][]*github.TreeEntry, len(shelves))
	for i, s := range shelves {
		sha, ok := resolved[s.dir]
		if !ok {
			continue
		}
		entries, err := fetch(sha)
		if err != nil {
			return nil, err
		}
		out[i] = entries
	}
	return out, nil
}

// Authored refuses a name whose file on the target branch is missing or not the agent's, with
// one refusal for both, as TestGitOpsMode shows.
func (g *gitOps) Authored(ctx context.Context, agent, name string) (time.Time, error) {
	f, err := g.read(ctx, g.watches, name, g.repo.Branch)
	if err != nil {
		return time.Time{}, err
	}
	if f == nil || f.author != agent {
		return time.Time{}, fmt.Errorf("nothing named %q is merged as yours", name)
	}
	return time.Time{}, nil
}

// list reads the agent's files on the shelf at ref, from the shelf's tree
// entries, then marks each name the agent has an open pull request for. A
// file whose blob SHA the cache already holds reuses its author and digest
// without a fetch. An undecodable file is logged and skipped, uncached;
// other errors fail the list.
func (g *gitOps) list(ctx context.Context, s shelf, agent string, pulls []*github.PullRequest, entries []*github.TreeEntry, ref string) ([]Receipt, error) {
	items := map[string]*Receipt{}
	for _, e := range entries {
		name, ok := strings.CutSuffix(path.Base(e.GetPath()), ".yaml")
		if e.GetType() != "blob" || !ok {
			continue
		}
		p := s.path(name)
		g.mu.Lock()
		cached, hit := g.cache[p]
		g.mu.Unlock()
		if hit && cached.sha == e.GetSHA() {
			if cached.author == agent {
				r := item(items, name)
				r.Digest, r.State = cached.digest, StateMerged
			}
			continue
		}
		f, err := g.read(ctx, s, name, ref)
		if err != nil {
			if errors.Is(err, errUndecodable) {
				if g.logger != nil {
					g.logger.WarnContext(ctx, "skipping undecodable file", "path", p, "error", err)
				}
				continue
			}
			return nil, err
		}
		if f != nil {
			g.mu.Lock()
			g.cache[p] = cachedFile{sha: e.GetSHA(), author: f.author, digest: f.digest}
			g.mu.Unlock()
			if f.author == agent {
				r := item(items, name)
				r.Digest, r.State = f.digest, StateMerged
			}
		}
	}
	prefix := g.repo.Owner + ":" + s.branch(agent, "")
	for _, pr := range pulls {
		if name, ok := strings.CutPrefix(pr.GetHead().GetLabel(), prefix); ok {
			r := item(items, name)
			r.State, r.PullRequest, r.Detail = StateProposed, pr.GetHTMLURL(), pr.GetTitle()
		}
	}
	return sorted(items), nil
}

// head returns the target branch's commit.
func (g *gitOps) head(ctx context.Context) (string, error) {
	ref, _, err := g.gh.Git.GetRef(ctx, g.repo.Owner, g.repo.Repo, "heads/"+g.repo.Branch)
	return ref.GetObject().GetSHA(), err
}

// propose commits name's file with content, or without the file when content is nil, on top
// of base. Then it points the agent's branch for name at that commit, and opens the branch's
// pull request or retitles the open one. Moving the branch after the commit keeps an open pull
// request from going empty (TestAFailedGitHubCallKeepsTheOpenPullRequest). base must be the
// commit the caller read the file at. Then a file of that name that someone else adds later
// conflicts with the pull request (TestAProposalNeverReplacesAFileMergedMeanwhile). Running it
// twice leaves one branch and one pull request, as TestGitOpsMode shows.
func (g *gitOps) propose(ctx context.Context, s shelf, agent, name, verb, base string, content *string) (string, error) {
	owner, repo, branch := g.repo.Owner, g.repo.Repo, s.branch(agent, name)
	title := fmt.Sprintf("%s %s %s for agent %s", verb, s.noun, name, agent)
	parent, _, err := g.gh.Git.GetCommit(ctx, owner, repo, base)
	if err != nil {
		return "", err
	}
	tree, _, err := g.gh.Git.CreateTree(ctx, owner, repo, parent.GetTree().GetSHA(), []*github.TreeEntry{
		{Path: new(s.path(name)), Mode: new("100644"), Type: new("blob"), Content: content}})
	if err != nil {
		return "", err
	}
	commit, _, err := g.gh.Git.CreateCommit(ctx, owner, repo, github.Commit{Message: &title, Tree: tree, Parents: []*github.Commit{parent}}, nil)
	if err != nil {
		return "", err
	}
	if _, _, err := g.gh.Git.CreateRef(ctx, owner, repo, github.CreateRef{Ref: "heads/" + branch, SHA: commit.GetSHA()}); err != nil {
		if e, ok := errors.AsType[*github.ErrorResponse](err); !ok || e.Message != "Reference already exists" {
			return "", err
		}
		if _, _, err := g.gh.Git.UpdateRef(ctx, owner, repo, "heads/"+branch, github.UpdateRef{SHA: commit.GetSHA(), Force: new(true)}); err != nil {
			return "", err
		}
	}
	pr, err := g.openPull(ctx, branch)
	if err != nil {
		return "", err
	}
	if pr != nil {
		pr, _, err = g.gh.PullRequests.Edit(ctx, owner, repo, pr.GetNumber(), &github.PullRequest{Title: &title})
		return pr.GetHTMLURL(), err
	}
	body := fmt.Sprintf("The agent `%s` proposed this through the kworkflow authoring server. Merging it lands the change; closing it drops the proposal.", agent)
	pr, _, err = g.gh.PullRequests.Create(ctx, owner, repo, github.CreatePullRequest{Title: &title, Head: branch, Base: g.repo.Branch, Body: &body})
	return pr.GetHTMLURL(), err
}

// withdraw closes the agent's open pull request for name and deletes its branch. It returns
// the closed pull request, or nil when none was open.
func (g *gitOps) withdraw(ctx context.Context, s shelf, agent, name string) (*github.PullRequest, error) {
	branch := s.branch(agent, name)
	pr, err := g.openPull(ctx, branch)
	if err != nil || pr == nil {
		return nil, err
	}
	if _, _, err := g.gh.PullRequests.Edit(ctx, g.repo.Owner, g.repo.Repo, pr.GetNumber(), &github.PullRequest{State: new("closed")}); err != nil {
		return nil, err
	}
	if _, err := g.gh.Git.DeleteRef(ctx, g.repo.Owner, g.repo.Repo, "heads/"+branch); err != nil {
		return nil, err
	}
	return pr, nil
}

func (g *gitOps) openPull(ctx context.Context, branch string) (*github.PullRequest, error) {
	pulls, _, err := g.gh.PullRequests.List(ctx, g.repo.Owner, g.repo.Repo, &github.PullRequestListOptions{State: "open", Head: g.repo.Owner + ":" + branch, Base: g.repo.Branch})
	if err != nil || len(pulls) == 0 {
		return nil, err
	}
	return pulls[0], nil
}

// file is a declaration's file in the repository. author is the agent its objects name.
type file struct {
	content, author, digest string
}

// read returns the file for name on the shelf at ref, a branch or a commit, or nil when
// there is none.
func (g *gitOps) read(ctx context.Context, s shelf, name, ref string) (*file, error) {
	rc, _, resp, err := g.gh.Repositories.GetContents(lookup(ctx), g.repo.Owner, g.repo.Repo, s.path(name), &github.RepositoryContentGetOptions{Ref: ref})
	if notFound(resp) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if rc == nil {
		return nil, fmt.Errorf("%s is a directory", s.path(name))
	}
	content, err := rc.GetContent()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errUndecodable, err)
	}
	f := &file{content: content}
	f.author, f.digest = s.read(content)
	return f, nil
}

func notFound(resp *github.Response) bool {
	return resp != nil && resp.StatusCode == http.StatusNotFound
}

// render writes objs as one file of YAML documents, with only the fields an author writes.
func render(objs ...client.Object) (string, error) {
	var docs []string
	for _, obj := range objs {
		u, err := authored(obj)
		if err != nil {
			return "", err
		}
		data, err := yaml.Marshal(u.Object)
		if err != nil {
			return "", err
		}
		docs = append(docs, string(data))
	}
	return strings.Join(docs, "---\n"), nil
}
