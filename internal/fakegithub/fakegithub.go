// Package fakegithub is an in-memory GitHub REST API for one repository, with only the
// calls the authoring server's GitOps mode and its tests make: branch refs, trees, commits,
// file contents and pull requests. It stands in for GitHub in tests.
package fakegithub

import (
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode"
)

// Pull is a pull request.
type Pull struct {
	Number      int
	Title, Body string
	Head, Base  string
	Open        bool
}

// Repo is one repository. Each commit is a whole tree of paths to contents, with one
// parent, and a branch names a commit. objects holds the trees by their own SHA.
type Repo struct {
	owner, name, base string

	mu       sync.Mutex
	token    string
	trees    map[string]map[string]string
	parents  map[string]string
	objects  map[string]map[string]string
	subtrees map[string][]treeEntry
	refs     map[string]string
	pulls    []*Pull
}

// New returns an empty repository with branch base, which accepts only token.
func New(owner, name, base, token string) *Repo {
	r := &Repo{owner: owner, name: name, base: base, token: token, trees: map[string]map[string]string{}, parents: map[string]string{}, objects: map[string]map[string]string{}, subtrees: map[string][]treeEntry{}, refs: map[string]string{}}
	r.refs[base] = r.commit("", map[string]string{})
	return r
}

// NewEmpty returns a repository with no branches or commits, as GitHub
// answers 409 for a tree lookup on one, which accepts only token.
func NewEmpty(owner, name, base, token string) *Repo {
	return &Repo{owner: owner, name: name, base: base, token: token, trees: map[string]map[string]string{}, parents: map[string]string{}, objects: map[string]map[string]string{}, subtrees: map[string][]treeEntry{}, refs: map[string]string{}}
}

// SetToken rotates the token the repository accepts.
func (r *Repo) SetToken(token string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.token = token
}

// File returns the content of file on branch.
func (r *Repo) File(branch, file string) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	content, ok := r.trees[r.refs[branch]][file]
	return content, ok
}

// Files lists the paths on branch.
func (r *Repo) Files(branch string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Sorted(maps.Keys(r.trees[r.refs[branch]]))
}

// Branches lists the branches.
func (r *Repo) Branches() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Sorted(maps.Keys(r.refs))
}

// Pulls returns every pull request, open or closed.
func (r *Repo) Pulls() []Pull {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []Pull
	for _, p := range r.pulls {
		out = append(out, *p)
	}
	return out
}

// Merge applies the changes pull request number made since its branch left the base onto
// the base, and closes it. It refuses a file both sides changed.
func (r *Repo) Merge(number int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.pull(number)
	if p == nil || !p.Open {
		return fmt.Errorf("no open pull request %d", number)
	}
	onBase := map[string]bool{}
	for c := r.refs[p.Base]; c != ""; c = r.parents[c] {
		onBase[c] = true
	}
	fork := r.refs[p.Head]
	for !onBase[fork] {
		fork = r.parents[fork]
	}
	from, to := r.trees[fork], r.trees[r.refs[p.Head]]
	tree := maps.Clone(r.trees[r.refs[p.Base]])
	for _, file := range slices.Concat(slices.Collect(maps.Keys(from)), slices.Collect(maps.Keys(to))) {
		switch {
		case from[file] == to[file]:
		case tree[file] != from[file] && tree[file] != to[file]:
			return fmt.Errorf("pull request %d has a conflict in %s", number, file)
		case to[file] == "":
			delete(tree, file)
		default:
			tree[file] = to[file]
		}
	}
	r.refs[p.Base] = r.commit(r.refs[p.Base], tree)
	p.Open = false
	return nil
}

func (r *Repo) commit(parent string, tree map[string]string) string {
	sha := fmt.Sprintf("%040x", len(r.trees)+1)
	r.trees[sha], r.parents[sha] = tree, parent
	r.store(tree)
	return sha
}

// treeEntry is one direct child of a subtree, as GET git/trees returns it.
type treeEntry struct {
	SHA  string `json:"sha"`
	Path string `json:"path"`
	Mode string `json:"mode"`
	Type string `json:"type"`
}

// store keeps tree under its own SHA, which it returns, and registers a subtree
// object per directory prefix, keyed by a deterministic SHA of the prefix and
// its contents, so GET git/trees/{sha} can serve each subtree non-recursively.
func (r *Repo) store(tree map[string]string) string {
	data, _ := json.Marshal(tree)
	sha := blobSHA(string(data))
	r.objects[sha] = tree
	if r.subtrees == nil {
		r.subtrees = map[string][]treeEntry{}
	}
	r.subtrees[sha] = r.subtreeEntries(tree, "")
	prefixes := map[string]bool{}
	for file := range tree {
		parts := strings.Split(file, "/")
		for i := 1; i < len(parts); i++ {
			prefixes[strings.Join(parts[:i], "/")] = true
		}
	}
	for _, prefix := range slices.Sorted(maps.Keys(prefixes)) {
		r.subtrees[r.subtreeSHA(tree, prefix)] = r.subtreeEntries(tree, prefix)
	}
	return sha
}

// subtreeEntries returns the direct children of prefix, blobs for files directly
// under it and trees for subdirectories, sorted by name.
func (r *Repo) subtreeEntries(tree map[string]string, prefix string) []treeEntry {
	dirs := map[string]bool{}
	files := map[string]string{}
	for _, file := range slices.Sorted(maps.Keys(tree)) {
		rest, ok := strings.CutPrefix(file, prefix+"/")
		if prefix == "" {
			rest, ok = file, true
		}
		if !ok {
			continue
		}
		if name, _, found := strings.Cut(rest, "/"); found {
			dirs[name] = true
		} else {
			files[rest] = tree[file]
		}
	}
	var entries []treeEntry
	for _, name := range slices.Sorted(maps.Keys(dirs)) {
		child := name
		if prefix != "" {
			child = prefix + "/" + name
		}
		// A non-recursive tree call names each entry by its name only.
		entries = append(entries, treeEntry{SHA: r.subtreeSHA(tree, child), Path: name, Mode: "040000", Type: "tree"})
	}
	for _, name := range slices.Sorted(maps.Keys(files)) {
		entries = append(entries, treeEntry{SHA: blobSHA(files[name]), Path: name, Mode: "100644", Type: "blob"})
	}
	slices.SortFunc(entries, func(a, b treeEntry) int { return strings.Compare(a.Path, b.Path) })
	return entries
}

// subtreeSHA is a deterministic SHA of prefix and the subtree under it.
func (r *Repo) subtreeSHA(tree map[string]string, prefix string) string {
	var b strings.Builder
	b.WriteString(prefix)
	for _, e := range r.subtreeEntries(tree, prefix) {
		fmt.Fprintf(&b, "\x00%s\x00%s\x00%s", e.Type, e.Path, e.SHA)
	}
	return blobSHA(b.String())
}

func (r *Repo) pull(number int) *Pull {
	if number < 1 || number > len(r.pulls) {
		return nil
	}
	return r.pulls[number-1]
}

func blobSHA(content string) string {
	sum := sha1.Sum([]byte(content))
	return hex.EncodeToString(sum[:])
}

// ServeHTTP answers the REST calls under /repos/{owner}/{name}.
func (r *Repo) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if req.Header.Get("Authorization") != "Bearer "+r.token {
		reply(w, http.StatusUnauthorized, map[string]any{"message": "Bad credentials"})
		return
	}
	prefix := "/repos/" + r.owner + "/" + r.name + "/"
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+prefix+"git/ref/heads/{branch...}", r.getRef)
	mux.HandleFunc("POST "+prefix+"git/refs", r.createRef)
	mux.HandleFunc("PATCH "+prefix+"git/refs/heads/{branch...}", r.updateRef)
	mux.HandleFunc("DELETE "+prefix+"git/refs/heads/{branch...}", r.deleteRef)
	mux.HandleFunc("GET "+prefix+"git/commits/{sha}", r.getCommit)
	mux.HandleFunc("GET "+prefix+"git/trees/{sha...}", r.getTree)
	mux.HandleFunc("POST "+prefix+"git/commits", r.createCommit)
	mux.HandleFunc("POST "+prefix+"git/trees", r.createTree)
	mux.HandleFunc("GET "+prefix+"contents/{path...}", r.getContents)
	mux.HandleFunc("PUT "+prefix+"contents/{path...}", r.putContents)
	mux.HandleFunc("GET "+prefix+"pulls", r.listPulls)
	mux.HandleFunc("POST "+prefix+"pulls", r.createPull)
	mux.HandleFunc("PATCH "+prefix+"pulls/{number}", r.editPull)
	mux.ServeHTTP(w, req)
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func notFound(w http.ResponseWriter) {
	reply(w, http.StatusNotFound, map[string]any{"message": "Not Found"})
}

func invalid(w http.ResponseWriter, message string) {
	reply(w, http.StatusUnprocessableEntity, map[string]any{"message": message})
}

// validBranch reports whether git accepts branch as a branch name, by the rules of
// git check-ref-format, which GitHub enforces.
func validBranch(branch string) bool {
	if branch == "@" || strings.HasSuffix(branch, ".") || strings.Contains(branch, "..") || strings.Contains(branch, "@{") ||
		strings.ContainsAny(branch, " ~^:?*[\\") || strings.IndexFunc(branch, unicode.IsControl) >= 0 {
		return false
	}
	for c := range strings.SplitSeq(branch, "/") {
		if c == "" || strings.HasPrefix(c, ".") || strings.HasSuffix(c, ".lock") {
			return false
		}
	}
	return true
}

// validPath reports whether GitHub accepts file as a path in a commit.
func validPath(file string) bool {
	for c := range strings.SplitSeq(file, "/") {
		if c == "" || c == "." || c == ".." || strings.EqualFold(c, ".git") {
			return false
		}
	}
	return true
}

func refJSON(branch, sha string) map[string]any {
	return map[string]any{"ref": "refs/heads/" + branch, "object": map[string]any{"type": "commit", "sha": sha}}
}

func (r *Repo) getRef(w http.ResponseWriter, req *http.Request) {
	branch := req.PathValue("branch")
	sha, ok := r.refs[branch]
	if !ok {
		notFound(w)
		return
	}
	reply(w, http.StatusOK, refJSON(branch, sha))
}

func (r *Repo) createRef(w http.ResponseWriter, req *http.Request) {
	var body struct{ Ref, SHA string }
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
		invalid(w, err.Error())
		return
	}
	branch, ok := strings.CutPrefix(body.Ref, "refs/heads/")
	switch {
	case !ok || r.trees[body.SHA] == nil:
		invalid(w, "Invalid request")
	case !validBranch(branch):
		invalid(w, "Reference name is invalid")
	case r.refs[branch] != "":
		invalid(w, "Reference already exists")
	default:
		r.refs[branch] = body.SHA
		reply(w, http.StatusCreated, refJSON(branch, body.SHA))
	}
}

func (r *Repo) updateRef(w http.ResponseWriter, req *http.Request) {
	branch := req.PathValue("branch")
	var body struct {
		SHA   string
		Force bool
	}
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
		invalid(w, err.Error())
		return
	}
	if r.refs[branch] == "" || r.trees[body.SHA] == nil {
		invalid(w, "Reference does not exist")
		return
	}
	ancestor := body.SHA
	for ancestor != "" && ancestor != r.refs[branch] {
		ancestor = r.parents[ancestor]
	}
	if ancestor == "" && !body.Force {
		invalid(w, "Update is not a fast forward")
		return
	}
	r.refs[branch] = body.SHA
	reply(w, http.StatusOK, refJSON(branch, body.SHA))
}

func (r *Repo) deleteRef(w http.ResponseWriter, req *http.Request) {
	branch := req.PathValue("branch")
	if r.refs[branch] == "" {
		invalid(w, "Reference does not exist")
		return
	}
	delete(r.refs, branch)
	w.WriteHeader(http.StatusNoContent)
}

func (r *Repo) commitJSON(sha string) map[string]any {
	return map[string]any{"sha": sha, "tree": map[string]any{"sha": r.store(r.trees[sha])}}
}

func (r *Repo) getCommit(w http.ResponseWriter, req *http.Request) {
	sha := req.PathValue("sha")
	if r.trees[sha] == nil {
		notFound(w)
		return
	}
	reply(w, http.StatusOK, r.commitJSON(sha))
}

func (r *Repo) getTree(w http.ResponseWriter, req *http.Request) {
	sha := req.PathValue("sha")
	if ref, dir, ok := strings.Cut(sha, ":"); ok {
		if len(r.refs) == 0 {
			reply(w, http.StatusConflict, map[string]any{"message": "Git Repository is empty."})
			return
		}
		head, ok := r.refs[ref]
		if !ok || r.trees[head] == nil {
			notFound(w)
			return
		}
		entries := r.subtreeEntries(r.trees[head], dir)
		if len(entries) == 0 {
			notFound(w)
			return
		}
		reply(w, http.StatusOK, map[string]any{"sha": sha, "tree": entries})
		return
	}
	entries, ok := r.subtrees[sha]
	if !ok {
		notFound(w)
		return
	}
	reply(w, http.StatusOK, map[string]any{"sha": sha, "tree": entries})
}

func (r *Repo) createCommit(w http.ResponseWriter, req *http.Request) {
	var body struct {
		Tree    string
		Parents []string
	}
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
		invalid(w, err.Error())
		return
	}
	if r.objects[body.Tree] == nil || len(body.Parents) != 1 || r.trees[body.Parents[0]] == nil {
		invalid(w, "Tree SHA or parent does not exist")
		return
	}
	reply(w, http.StatusCreated, r.commitJSON(r.commit(body.Parents[0], r.objects[body.Tree])))
}

// createTree writes entries over base_tree. An entry without content removes its file.
func (r *Repo) createTree(w http.ResponseWriter, req *http.Request) {
	var body struct {
		Base string `json:"base_tree"`
		Tree []struct {
			Path    string
			Content *string
		}
	}
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
		invalid(w, err.Error())
		return
	}
	if r.objects[body.Base] == nil {
		invalid(w, "base_tree is not a valid tree oid")
		return
	}
	tree := maps.Clone(r.objects[body.Base])
	for _, e := range body.Tree {
		_, exists := tree[e.Path]
		switch {
		case !validPath(e.Path):
			invalid(w, "tree.path contains a malformed path component")
			return
		case e.Content != nil:
			tree[e.Path] = *e.Content
		case !exists:
			invalid(w, "GitRPC::BadObjectState")
			return
		default:
			delete(tree, e.Path)
		}
	}
	reply(w, http.StatusCreated, map[string]any{"sha": r.store(tree)})
}

// branch is the request's ref, or the base branch, as GitHub defaults to.
func (r *Repo) branch(req *http.Request) string {
	if ref := req.URL.Query().Get("ref"); ref != "" {
		return ref
	}
	return r.base
}

func fileJSON(file, content string) map[string]any {
	return map[string]any{"type": "file", "name": path.Base(file), "path": file, "sha": blobSHA(content), "encoding": "", "content": content}
}

func (r *Repo) getContents(w http.ResponseWriter, req *http.Request) {
	sha := r.branch(req)
	if head, ok := r.refs[sha]; ok {
		sha = head
	}
	if r.trees[sha] == nil {
		notFound(w)
		return
	}
	tree, want := r.trees[sha], req.PathValue("path")
	if content, ok := tree[want]; ok {
		reply(w, http.StatusOK, fileJSON(want, content))
		return
	}
	entries := []map[string]any{}
	for file, content := range tree {
		rest, ok := strings.CutPrefix(file, want+"/")
		if !ok || strings.Contains(rest, "/") {
			continue
		}
		entry := fileJSON(file, content)
		delete(entry, "content")
		entries = append(entries, entry)
	}
	if len(entries) == 0 {
		notFound(w)
		return
	}
	reply(w, http.StatusOK, entries)
}

type change struct {
	Message string
	Content []byte
	SHA     string
	Branch  string
}

// putContents commits one file to the change's branch. A change to an existing file
// must name its current blob, as GitHub requires.
func (r *Repo) putContents(w http.ResponseWriter, req *http.Request) {
	file := req.PathValue("path")
	if !validPath(file) {
		invalid(w, "path contains a malformed path component")
		return
	}
	var c change
	if err := json.NewDecoder(req.Body).Decode(&c); err != nil {
		invalid(w, err.Error())
		return
	}
	head, ok := r.refs[c.Branch]
	if !ok {
		notFound(w)
		return
	}
	tree := maps.Clone(r.trees[head])
	current, exists := tree[file]
	if exists && c.SHA != blobSHA(current) || !exists && c.SHA != "" {
		reply(w, http.StatusConflict, map[string]any{"message": "sha does not match"})
		return
	}
	tree[file] = string(c.Content)
	r.refs[c.Branch] = r.commit(head, tree)
	reply(w, http.StatusOK, map[string]any{"commit": map[string]any{"sha": r.refs[c.Branch], "message": c.Message}})
}

func (r *Repo) pullJSON(p *Pull) map[string]any {
	state := "closed"
	if p.Open {
		state = "open"
	}
	return map[string]any{
		"number":   p.Number,
		"title":    p.Title,
		"body":     p.Body,
		"state":    state,
		"html_url": fmt.Sprintf("https://github.com/%s/%s/pull/%d", r.owner, r.name, p.Number),
		"head":     map[string]any{"ref": p.Head, "label": r.owner + ":" + p.Head},
		"base":     map[string]any{"ref": p.Base, "label": r.owner + ":" + p.Base},
	}
}

func (r *Repo) listPulls(w http.ResponseWriter, req *http.Request) {
	q := req.URL.Query()
	out := []map[string]any{}
	for _, p := range r.pulls {
		if !p.Open ||
			q.Get("head") != "" && q.Get("head") != r.owner+":"+p.Head ||
			q.Get("base") != "" && q.Get("base") != p.Base {
			continue
		}
		out = append(out, r.pullJSON(p))
	}
	reply(w, http.StatusOK, out)
}

func (r *Repo) createPull(w http.ResponseWriter, req *http.Request) {
	var body struct{ Title, Body, Head, Base string }
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
		invalid(w, err.Error())
		return
	}
	if r.refs[body.Head] == "" || r.refs[body.Base] == "" {
		invalid(w, "Validation Failed")
		return
	}
	for _, p := range r.pulls {
		if p.Open && p.Head == body.Head {
			invalid(w, "A pull request already exists for "+r.owner+":"+body.Head)
			return
		}
	}
	p := &Pull{Number: len(r.pulls) + 1, Title: body.Title, Body: body.Body, Head: body.Head, Base: body.Base, Open: true}
	r.pulls = append(r.pulls, p)
	reply(w, http.StatusCreated, r.pullJSON(p))
}

func (r *Repo) editPull(w http.ResponseWriter, req *http.Request) {
	number, _ := strconv.Atoi(req.PathValue("number"))
	p := r.pull(number)
	if p == nil {
		notFound(w)
		return
	}
	var body struct{ Title, State *string }
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
		invalid(w, err.Error())
		return
	}
	if body.Title != nil {
		p.Title = *body.Title
	}
	if body.State != nil {
		p.Open = *body.State == "open"
	}
	reply(w, http.StatusOK, r.pullJSON(p))
}
