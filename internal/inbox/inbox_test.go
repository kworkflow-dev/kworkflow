package inbox

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/kworkflow-dev/kworkflow/internal/encryption"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
	"github.com/kworkflow-dev/kworkflow/internal/people"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// counted returns how many requests kw_inbox_requests_total has recorded for this route and
// outcome since the call.
func counted(t *testing.T, route, outcome string) func() float64 {
	t.Helper()
	labels := map[string]string{"route": route, "outcome": outcome}
	before := metricstest.Value(t, "kw_inbox_requests_total", labels)
	return func() float64 { return metricstest.Value(t, "kw_inbox_requests_total", labels) - before }
}

// waitingNow is what each gauge of ib.Waiting says in one scrape.
func waitingNow(t *testing.T, ib *Inbox) map[string]float64 {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(ib.Waiting())
	families, err := reg.Gather()
	require.NoError(t, err)
	got := map[string]float64{}
	for _, f := range families {
		got[f.GetName()] = f.GetMetric()[0].GetGauge().GetValue()
	}
	return got
}

func TestIdentify(t *testing.T) {
	tokens := Tokens{"secret": {User: "alice", Groups: []string{"g"}}}
	req := func(header string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		if header != "" {
			r.Header.Set("Authorization", header)
		}
		return r
	}
	if id, ok := tokens.identify(req("Bearer secret")); !ok || id.User != "alice" {
		t.Errorf("valid token: %v %v", id, ok)
	}
	for _, h := range []string{"", "Bearer ", "Bearer wrong", "secret-but-longer"} {
		if _, ok := tokens.identify(req(h)); ok {
			t.Errorf("%q was accepted", h)
		}
	}
	// An empty token must not match, even if a misconfigured file maps one.
	empty := Tokens{"": {User: "ghost"}}
	if _, ok := empty.identify(req("")); ok {
		t.Error("an empty token authenticated")
	}
}

func TestATokensFileNamesAGitHubID(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, os.WriteFile(path, []byte(`{
		"number": {"user": "a", "accounts": {"github": "octocat", "githubID": 583231}},
		"text":   {"user": "b", "accounts": {"githubID": "583231"}},
		"login":  {"user": "c", "accounts": {"github": 583231, "githubID": "octocat"}}}`), 0o600))
	tokens, err := LoadTokens(t.Context(), path, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	require.Equal(t, map[string]string{"github": "octocat", "githubID": "583231"}, tokens["number"].Accounts)
	require.Equal(t, "583231", tokens["text"].Accounts["githubID"])
	require.Empty(t, tokens["login"].Accounts["github"]+tokens["login"].Accounts["githubID"], "a number is no login, and a login is no ID")
	require.True(t, (&Inbox{Tokens: Tokens{"t": tokens["text"]}}).Maps("github"))
	require.False(t, (&Inbox{Tokens: Tokens{"t": tokens["login"]}}).Maps("github"))
}

func TestABadAccountInATokensFileIsLoggedAndLeftOut(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, os.WriteFile(path, []byte(`{
		"alice-secret": {"user": "alice", "accounts": {"githubID": "0583231"}},
		"bob-secret":   {"user": "bob", "accounts": {"githubID": 42}},
		"carol-secret": {"user": "carol", "accounts": {"github": 777, "kubernetes": " "}}}`), 0o600))
	var log bytes.Buffer
	tokens, err := LoadTokens(t.Context(), path, slog.New(slog.NewJSONHandler(&log, nil)))
	require.NoError(t, err)

	var logged []string
	for line := range strings.Lines(log.String()) {
		var entry struct{ Level, User, Account string }
		require.NoError(t, json.Unmarshal([]byte(line), &entry))
		logged = append(logged, entry.Level+" "+entry.User+" "+entry.Account)
	}
	require.ElementsMatch(t, []string{"ERROR alice githubID", "ERROR carol github"}, logged)
	for _, secret := range []string{"-secret", "583231", "777"} {
		require.NotContains(t, log.String(), secret)
	}

	fromGitHub := approval()
	fromGitHub.Initiator, fromGitHub.InitiatorAccounts, fromGitHub.InitiatorSystem = "octocat", []string{"githubID:583231"}, engine.SystemGitHub
	mux := http.NewServeMux()
	(&Inbox{Temporal: &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{task(t, "pr", fromGitHub)}}, Tokens: tokens, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	require.Empty(t, listedIDs(t, call(mux, http.MethodGet, "/v1/tasks", "alice-secret", "")), "alice signs in, and nothing tells her from the starter")
	require.Contains(t, engine.InitiatorRefusal(engine.Starter{Initiator: "octocat", InitiatorSystem: engine.SystemGitHub, InitiatorAccounts: []string{"githubID:583231"}}, "alice", tokens["alice-secret"].Accounts), "knows no github account for alice")
	require.Equal(t, []string{"pr"}, listedIDs(t, call(mux, http.MethodGet, "/v1/tasks", "bob-secret", "")))
}

func TestLoadTokens(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens.json")
	if err := os.WriteFile(path, []byte(`{"t":{"user":"a","groups":["g"],"accounts":{"github":" octocat\n","kubernetes":" "}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	tokens, err := LoadTokens(t.Context(), path, slog.New(slog.DiscardHandler))
	if err != nil || tokens["t"].User != "a" || tokens["t"].Accounts["github"] != "octocat" {
		t.Fatalf("%v %v", tokens, err)
	}
	if ib := (&Inbox{Tokens: tokens}); !ib.Maps("github") || ib.Maps("kubernetes") {
		t.Error("the inbox maps a system exactly when a token names an account in it")
	}
	if err := os.WriteFile(path, []byte(`nope`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadTokens(t.Context(), path, slog.New(slog.DiscardHandler)); err == nil {
		t.Error("expected a parse error")
	}
}

// publish updates the mounted Secret the way the kubelet does: it writes a new timestamped
// directory, renames a symlink over ..data, then removes the old directory. The file itself
// is never written in place.
func publish(t *testing.T, dir, version, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, version), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, version, "tokens.json"), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	old, _ := os.Readlink(filepath.Join(dir, "..data"))
	if err := os.Symlink(version, filepath.Join(dir, "..data_tmp")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, "..data_tmp"), filepath.Join(dir, "..data")); err != nil {
		t.Fatal(err)
	}
	if old != "" {
		if err := os.RemoveAll(filepath.Join(dir, old)); err != nil {
			t.Fatal(err)
		}
	}
	link := filepath.Join(dir, "tokens.json")
	if _, err := os.Lstat(link); err != nil {
		if err := os.Symlink(filepath.Join("..data", "tokens.json"), link); err != nil {
			t.Fatal(err)
		}
	}
}

func watchTokens(t *testing.T, dir string) *TokensFile {
	t.Helper()
	tokens, err := WatchTokens(t.Context(), filepath.Join(dir, "tokens.json"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return tokens
}

// A token added to the mounted file works without a restart, and a removed token stops
// working once the watcher sees the change. A file that can't be parsed accepts no token,
// so revoking can't be undone by breaking the file.
func TestTokensFileChangesTakeEffectWithoutARestart(t *testing.T) {
	dir := t.TempDir()
	publish(t, dir, "v1", `{"alice-token":{"user":"alice"}}`)
	mux := http.NewServeMux()
	(&Inbox{Temporal: &fakeTemporal{}, Tokens: watchTokens(t, dir), Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	status := func(token string) int { return call(mux, http.MethodGet, "/v1/tasks", token, "").Code }
	await := func(what, token string, want int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for status(token) != want {
			if time.Now().After(deadline) {
				t.Fatalf("%s: status = %d, want %d", what, status(token), want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	if got := status("alice-token"); got != http.StatusOK {
		t.Fatalf("alice at startup: status = %d", got)
	}
	if got := status("bob-token"); got != http.StatusUnauthorized {
		t.Fatalf("bob before he is added: status = %d", got)
	}

	publish(t, dir, "v2", `{"alice-token":{"user":"alice"},"bob-token":{"user":"bob"}}`)
	await("added token", "bob-token", http.StatusOK)

	publish(t, dir, "v3", `{"bob-token":{"user":"bob"}}`)
	await("removed token", "alice-token", http.StatusUnauthorized)
	if got := status("bob-token"); got != http.StatusOK {
		t.Errorf("kept token: status = %d", got)
	}

	publish(t, dir, "v4", `nope`)
	await("token with a broken file", "bob-token", http.StatusUnauthorized)
	publish(t, dir, "v5", `{"bob-token":{"user":"bob"}}`)
	await("token after the file is fixed", "bob-token", http.StatusOK)
}

// followTokens follows the tokens file in dir through channels the test drives, in place
// of a watcher.
func followTokens(t *testing.T, dir string, retry time.Duration) (*TokensFile, chan<- fsnotify.Event, chan<- error) {
	t.Helper()
	path := filepath.Join(dir, "tokens.json")
	tokens, err := LoadTokens(t.Context(), path, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	f := &TokensFile{path: path, logger: slog.New(slog.DiscardHandler), retry: retry}
	f.tokens.Store(&tokens)
	events, errs := make(chan fsnotify.Event), make(chan error)
	go f.watch(t.Context(), events, errs)
	return f, events, errs
}

// awaitToken waits until token is accepted, or not, as want says.
func awaitToken(t *testing.T, f *TokensFile, what, token string, want bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for _, ok := f.current()[token]; ok != want; _, ok = f.current()[token] {
		if time.Now().After(deadline) {
			t.Fatalf("%s: %s accepted = %v, want %v", what, token, ok, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A load that fails is retried until it succeeds, so a read error that clears with no
// further change to the directory doesn't keep static tokens locked out.
func TestTokensFileRetriesAFailedLoad(t *testing.T) {
	const retry = 50 * time.Millisecond
	dir := t.TempDir()
	publish(t, dir, "v1", `{"alice-token":{"user":"alice"}}`)
	f, events, _ := followTokens(t, dir, retry)

	file := filepath.Join(dir, "v1", "tokens.json")
	if err := os.WriteFile(file, []byte(`nope`), 0o600); err != nil {
		t.Fatal(err)
	}
	events <- fsnotify.Event{}
	awaitToken(t, f, "after a failed load", "alice-token", false)
	time.Sleep(3 * retry) // let retries fail too, so the next one has to keep going

	if err := os.WriteFile(file, []byte(`{"alice-token":{"user":"alice"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	awaitToken(t, f, "after the file is readable again", "alice-token", true)
}

// A watcher error, such as an inotify overflow, may mean dropped events, so it reloads.
func TestTokensFileReloadsAfterAWatcherError(t *testing.T) {
	dir := t.TempDir()
	publish(t, dir, "v1", `{"alice-token":{"user":"alice"}}`)
	f, _, errs := followTokens(t, dir, tokensRetry)

	if err := os.WriteFile(filepath.Join(dir, "v1", "tokens.json"), []byte(`{"bob-token":{"user":"bob"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	errs <- fsnotify.ErrEventOverflow
	awaitToken(t, f, "after a watcher error", "bob-token", true)
}

func TestWatchTokensFailsOnABadFile(t *testing.T) {
	dir := t.TempDir()
	publish(t, dir, "v1", `nope`)
	if _, err := WatchTokens(t.Context(), filepath.Join(dir, "tokens.json"), slog.New(slog.DiscardHandler)); err == nil {
		t.Error("expected a parse error")
	}
}

// A token in every version stays accepted while updates land back to back, and the last
// version is loaded once they stop. Reloading mid-update can find the old version's
// directory already removed, which would reject every static token.
func TestTokensFileUpdateIsSafeUnderConcurrentRequests(t *testing.T) {
	dir := t.TempDir()
	publish(t, dir, "v0", `{"alice-token":{"user":"alice"}}`)
	ib := &Inbox{Tokens: watchTokens(t, dir), Logger: slog.New(slog.DiscardHandler)}

	done := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				r := httptest.NewRequest(http.MethodGet, "/", nil)
				r.Header.Set("Authorization", "Bearer alice-token")
				if _, err := ib.identify(r); err != nil {
					t.Errorf("alice during updates: %v", err)
					return
				}
			}
		})
	}
	const updates = 50
	for i := range updates {
		publish(t, dir, "v"+strconv.Itoa(i+1), `{"alice-token":{"user":"alice"},"n":{"user":"`+strconv.Itoa(i)+`"}}`)
	}
	want := strconv.Itoa(updates - 1)
	deadline := time.Now().Add(5 * time.Second)
	for ib.Tokens.current()["n"].User != want && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	close(done)
	wg.Wait()
	if got := ib.Tokens.current()["n"].User; got != want {
		t.Errorf("after the last update the tokens are version %q, want %s", got, want)
	}
}

func TestRoutesRequireAuthExceptThePage(t *testing.T) {
	mux := http.NewServeMux()
	(&Inbox{Tokens: Tokens{"secret": {User: "alice"}}, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)

	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	if w.Code != http.StatusOK {
		t.Errorf("page: status = %d", w.Code)
	}
	for _, target := range []struct{ method, path string }{
		{http.MethodGet, "/v1/tasks"},
		{http.MethodGet, "/v1/runs"},
		{http.MethodGet, "/v1/runs/team-a/t/abc"},
		{http.MethodGet, "/v1/tasks/run/team-a/t/abc/ship/h"},
		{http.MethodPost, "/v1/tasks/respond"},
		{http.MethodPost, "/v1/runs/team-a/t/abc/messages"},
		{http.MethodPost, "/v1/runs/team-a/t/abc/cancel"},
		{http.MethodPost, "/v1/runs/team-a/t/abc/interrupt"},
		{http.MethodPost, "/v1/runs/team-a/wf"},
		{http.MethodPost, "/v1/conversations/team-a/coder/k/messages"},
		{http.MethodGet, "/v1/conversations/team-a/coder"},
		{http.MethodGet, "/v1/conversations/team-a/coder/k"},
	} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(target.method, target.path, nil))
		if w.Code != http.StatusUnauthorized {
			t.Errorf("%s %s: status = %d", target.method, target.path, w.Code)
		}
	}
}

type fakeTemporal struct {
	// Client panics on a call fakeTemporal doesn't fake.
	client.Client
	executions []*workflowpb.WorkflowExecutionInfo
	pageSize   int
	listErr    error
	// tokenErr is returned when a call carries a non-empty NextPageToken.
	tokenErr    error
	describeErr error
	updateErr   error
	getErr      error
	decision    engine.Decision
	assignees   []string
	closedRuns  []string
	open        int64

	counts    sync.Mutex
	calls     int
	queries   []string
	pageSizes []int32
	tokens    []string
	updates   []client.UpdateWorkflowOptions
}

func (f *fakeTemporal) CountWorkflow(_ context.Context, req *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error) {
	f.counts.Lock()
	defer f.counts.Unlock()
	f.calls++
	f.queries = append(f.queries, req.Query)
	if f.listErr != nil {
		return nil, f.listErr
	}
	return &workflowservice.CountWorkflowExecutionsResponse{Count: f.open}, nil
}

func (f *fakeTemporal) ListWorkflow(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	f.calls++
	f.queries = append(f.queries, req.Query)
	f.pageSizes = append(f.pageSizes, req.PageSize)
	f.tokens = append(f.tokens, string(req.NextPageToken))
	// Standard SQL visibility, such as Postgres, rejects ORDER BY.
	if strings.Contains(req.Query, "ORDER BY") {
		return nil, errors.New("invalid query: operation is not supported: 'ORDER BY' clause")
	}
	if len(req.NextPageToken) > 0 && f.tokenErr != nil {
		return nil, f.tokenErr
	}
	if f.listErr != nil {
		return nil, f.listErr
	}
	execs := f.executions
	if strings.Contains(req.Query, "CloseTime > ") {
		execs = slices.DeleteFunc(slices.Clone(execs), func(e *workflowpb.WorkflowExecutionInfo) bool { return e.CloseTime == nil })
	}
	if _, is, ok := strings.Cut(req.Query, "ParentWorkflowId IS "); ok {
		execs = slices.DeleteFunc(slices.Clone(execs), func(e *workflowpb.WorkflowExecutionInfo) bool {
			return (e.ParentExecution == nil) != strings.HasPrefix(is, "NULL")
		})
	}
	if _, terms, ok := strings.Cut(req.Query, "WorkflowId STARTS_WITH '"); ok {
		var prefixes []string
		for term := range strings.SplitSeq(terms, "WorkflowId STARTS_WITH '") {
			prefix, _, _ := strings.Cut(term, "'")
			prefixes = append(prefixes, prefix)
		}
		execs = slices.DeleteFunc(slices.Clone(execs), func(e *workflowpb.WorkflowExecutionInfo) bool {
			return !slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(e.Execution.WorkflowId, p) })
		})
	}
	start, _ := strconv.Atoi(string(req.NextPageToken))
	end := len(execs)
	if size := cmp.Or(f.pageSize, int(req.PageSize)); size > 0 {
		end = min(start+size, end)
	}
	resp := &workflowservice.ListWorkflowExecutionsResponse{Executions: execs[start:end]}
	if end < len(execs) {
		resp.NextPageToken = []byte(strconv.Itoa(end))
	}
	return resp, nil
}

// DescribeWorkflow names a task's current run, as "r-" and its ID, and holds no memo. Only
// a real server with external storage lists a memo that DescribeWorkflow then resolves.
func (f *fakeTemporal) DescribeWorkflow(_ context.Context, id, _ string) (*client.WorkflowExecutionDescription, error) {
	f.calls++
	if f.describeErr != nil {
		return nil, f.describeErr
	}
	return &client.WorkflowExecutionDescription{
		WorkflowExecution:     workflow.Execution{ID: id, RunID: "r-" + id},
		WorkflowType:          workflow.Type{Name: engine.HumanTaskWorkflowName},
		TypedSearchAttributes: temporal.NewSearchAttributes(engine.AssigneesKey.ValueSet(f.assignees))}, nil
}

type fakeHandle struct {
	client.WorkflowUpdateHandle
	f *fakeTemporal
}

func (h fakeHandle) Get(_ context.Context, ptr any) error {
	if h.f.getErr != nil {
		return h.f.getErr
	}
	*ptr.(*engine.Decision) = h.f.decision
	return nil
}

// fakeRun is a closed task's run, whose result is the fake's decision.
type fakeRun struct {
	client.WorkflowRun
	f *fakeTemporal
}

func (r fakeRun) Get(_ context.Context, ptr any) error {
	*ptr.(*engine.Decision) = r.f.decision
	return nil
}

func (f *fakeTemporal) GetWorkflow(_ context.Context, _, runID string) client.WorkflowRun {
	f.closedRuns = append(f.closedRuns, runID)
	return fakeRun{f: f}
}

func (f *fakeTemporal) UpdateWorkflow(_ context.Context, o client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	f.calls++
	f.updates = append(f.updates, o)
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	return fakeHandle{f: f}, nil
}

func execution(id string) *workflowpb.WorkflowExecutionInfo {
	return &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: "r-" + id},
		Status:    enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		StartTime: timestamppb.New(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)),
	}
}

var (
	created  = time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
	deadline = created.Add(time.Hour)
)

// task is a listed HumanTask whose memo the engine wrote.
func task(t *testing.T, id string, m engine.TaskMemo) *workflowpb.WorkflowExecutionInfo {
	t.Helper()
	payload, err := converter.GetDefaultDataConverter().ToPayload(m)
	if err != nil {
		t.Fatal(err)
	}
	e := execution(id)
	e.Memo = &commonpb.Memo{Fields: map[string]*commonpb.Payload{engine.TaskMemoField: payload}}
	return e
}

func approval() engine.TaskMemo {
	return engine.TaskMemo{
		Namespace: "team-a", Workflow: "review", Step: "ship", Kind: engine.KindApproval, Title: "Ship?",
		CreatedAt: created, DeadlineAt: &deadline,
		Initiator: "bob", ExcludeInitiator: true,
	}
}

func newMux(f *fakeTemporal) http.Handler {
	mux := http.NewServeMux()
	(&Inbox{
		Temporal: f,
		Tokens: Tokens{
			"alice-token": {User: "alice", Groups: []string{"eng"}, Accounts: map[string]string{"github": "alice-gh"}},
			"bob-token":   {User: "bob", Accounts: map[string]string{"github": "octocat"}},
			"carol-token": {User: "carol", Accounts: map[string]string{"githubID": "583231"}},
			"dave-token":  {User: "dave", Accounts: map[string]string{"githubID": "42"}},
			"odd-token":   {User: `o'brien\`, Groups: []string{"a') OR ('1' = '1"}},
			"erin-token":  {User: "erin", chats: []string{"slack:T1/U1"}},
		},
		SigningKey: inboxkey.Key,
		Logger:     slog.New(slog.DiscardHandler),
	}).Routes(mux)
	return mux
}

func call(h http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func listedIDs(t *testing.T, w *httptest.ResponseRecorder) []string {
	t.Helper()
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	var got struct {
		Tasks []struct {
			ID string `json:"id"`
		} `json:"tasks"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	ids := []string{}
	for _, task := range got.Tasks {
		ids = append(ids, task.ID)
	}
	return ids
}

func TestListTasksAsksForTheCallersAssignmentsInOneCall(t *testing.T) {
	f := &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{task(t, "mine", approval()), task(t, "byGroup", approval())}}
	if ids := listedIDs(t, call(newMux(f), http.MethodGet, "/v1/tasks", "alice-token", "")); !slices.Equal(ids, []string{"mine", "byGroup"}) {
		t.Errorf("listed %v", ids)
	}
	const want = "WorkflowType = 'HumanTask_v1' AND ExecutionStatus = 'Running' AND KwAssignees IN ('user:alice', 'group:eng')"
	if f.calls != 1 || f.queries[0] != want {
		t.Errorf("calls = %d, queries = %q", f.calls, f.queries)
	}
}

func TestListTasksReadsEveryPage(t *testing.T) {
	f := &fakeTemporal{pageSize: 2, executions: []*workflowpb.WorkflowExecutionInfo{
		task(t, "a", approval()), task(t, "b", approval()), task(t, "c", approval()),
	}}
	if ids := listedIDs(t, call(newMux(f), http.MethodGet, "/v1/tasks", "alice-token", "")); !slices.Equal(ids, []string{"a", "b", "c"}) {
		t.Errorf("listed %v", ids)
	}
}

func TestListTasksQuotesNames(t *testing.T) {
	f := &fakeTemporal{}
	call(newMux(f), http.MethodGet, "/v1/tasks", "odd-token", "")
	const want = `WorkflowType = 'HumanTask_v1' AND ExecutionStatus = 'Running' AND KwAssignees IN ('user:o\'brien\\', 'group:a\') OR (\'1\' = \'1')`
	if f.queries[0] != want {
		t.Errorf("query = %s", f.queries[0])
	}
}

func TestListTasksHidesATaskFromItsExcludedInitiator(t *testing.T) {
	open := approval()
	open.ExcludeInitiator = false
	f := &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{task(t, "excluded", approval()), task(t, "allowed", open)}}
	if ids := listedIDs(t, call(newMux(f), http.MethodGet, "/v1/tasks", "bob-token", "")); !slices.Equal(ids, []string{"allowed"}) {
		t.Errorf("the initiator was listed %v", ids)
	}
	if ids := listedIDs(t, call(newMux(f), http.MethodGet, "/v1/tasks", "alice-token", "")); len(ids) != 2 {
		t.Errorf("another assignee was listed %v", ids)
	}
}

func TestListTasksMatchesTheInitiatorByTheirAccountInItsSystem(t *testing.T) {
	fromGitHub := approval()
	fromGitHub.Initiator, fromGitHub.InitiatorSystem = "octocat", engine.SystemGitHub
	otherCase := fromGitHub
	otherCase.Initiator = "OctoCat"
	renamed := fromGitHub
	renamed.Initiator, renamed.InitiatorAccounts = "octocat-2", []string{"githubID:583231"}
	f := &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{task(t, "pr", fromGitHub), task(t, "pr-other-case", otherCase), task(t, "pr-renamed", renamed)}}
	h := newMux(f)
	for token, want := range map[string][]string{
		"alice-token": {"pr", "pr-other-case", "pr-renamed"},
		"bob-token":   {"pr-renamed"},
		"carol-token": {},
		"dave-token":  {"pr-renamed"},
		"odd-token":   {},
	} {
		if ids := listedIDs(t, call(h, http.MethodGet, "/v1/tasks", token, "")); !slices.Equal(ids, want) {
			t.Errorf("%s listed %v, want %v", token, ids, want)
		}
	}
}

// erin started the run from Slack under another name. The list leaves the task out for her, and
// her sender has the same chat account.
func TestTheStarterIsKnownByChatAccountInTheListAndAsASender(t *testing.T) {
	fromSlack := approval()
	fromSlack.Initiator, fromSlack.InitiatorSystem, fromSlack.InitiatorAccounts = "erin-old", engine.SystemInbox, []string{"slack:T1/U1"}
	h := newMux(&fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{task(t, "from-slack", fromSlack)}})
	require.Equal(t, []string{"from-slack"}, listedIDs(t, call(h, http.MethodGet, "/v1/tasks", "alice-token", "")))
	require.Empty(t, listedIDs(t, call(h, http.MethodGet, "/v1/tasks", "erin-token", "")))
	require.Equal(t, []string{"slack:T1/U1"}, Caller{person: Identity{User: "erin", chats: []string{"slack:T1/U1"}}}.sender().CheckedAccounts)
}

func TestListTasksDecryptsTheMemo(t *testing.T) {
	keys := t.TempDir()
	for name, content := range map[string]string{"current": "k1", "k1": base64.StdEncoding.EncodeToString(make([]byte, 32))} {
		if err := os.WriteFile(filepath.Join(keys, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	codec, err := encryption.Load(keys, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	dc := converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), codec)
	payload, err := dc.ToPayload(approval())
	if err != nil {
		t.Fatal(err)
	}
	e := execution("sealed")
	e.Memo = &commonpb.Memo{Fields: map[string]*commonpb.Payload{engine.TaskMemoField: payload}}

	mux := http.NewServeMux()
	(&Inbox{Temporal: &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{e}}, Tokens: Tokens{"alice-token": {User: "alice"}},
		DataConverter: dc, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	w := call(mux, http.MethodGet, "/v1/tasks", "alice-token", "")
	if ids := listedIDs(t, w); !slices.Equal(ids, []string{"sealed"}) || !strings.Contains(w.Body.String(), `"title":"Ship?"`) {
		t.Errorf("listed %s", w.Body)
	}
}

// One task the inbox can't read must not hide the rest of the caller's inbox.
func TestListTasksSkipsATaskItCannotRead(t *testing.T) {
	broken := execution("broken")
	broken.Memo = &commonpb.Memo{Fields: map[string]*commonpb.Payload{engine.TaskMemoField: {
		Metadata: map[string][]byte{converter.MetadataEncoding: []byte(converter.MetadataEncodingJSON)},
		Data:     []byte("not json"),
	}}}
	f := &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{broken, task(t, "readable", approval())}}
	if ids := listedIDs(t, call(newMux(f), http.MethodGet, "/v1/tasks", "alice-token", "")); !slices.Equal(ids, []string{"readable"}) {
		t.Errorf("listed %v", ids)
	}
}

func TestListTasksWithNothingWaitingIsAnEmptyList(t *testing.T) {
	w := call(newMux(&fakeTemporal{}), http.MethodGet, "/v1/tasks", "alice-token", "")
	if !strings.Contains(w.Body.String(), `"tasks":[]`) {
		t.Errorf("body = %s", w.Body)
	}
}

func TestListTasksOutageIs503(t *testing.T) {
	w := call(newMux(&fakeTemporal{listErr: errors.New("connection refused")}), http.MethodGet, "/v1/tasks", "alice-token", "")
	if w.Code != http.StatusServiceUnavailable || strings.Contains(w.Body.String(), "connection refused") {
		t.Errorf("status = %d, body = %s", w.Code, w.Body)
	}
}

func TestTaskItemWireShape(t *testing.T) {
	m := approval()
	m.Body = "It adds a **test**."
	m.Tools = []kagent.Tool{{ID: "t1", Name: "deploy", Args: map[string]any{"env": "prod"}}}
	f := &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{task(t, "task-1", m)}}
	w := call(newMux(f), http.MethodGet, "/v1/tasks", "alice-token", "")
	var got struct {
		Tasks []json.RawMessage `json:"tasks"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || len(got.Tasks) != 1 {
		t.Fatalf("%v: %s", err, w.Body)
	}
	const want = `{"id":"task-1","kind":"approval","title":"Ship?","body":"It adds a **test**.","namespace":"team-a","workflow":"review","step":"ship",` +
		`"tools":[{"id":"t1","name":"deploy","args":{"env":"prod"}}],"createdAt":"2026-01-02T03:00:00Z","deadlineAt":"2026-01-02T04:00:00Z"}`
	if string(got.Tasks[0]) != want {
		t.Errorf("task item wire shape changed\n got: %s\nwant: %s", got.Tasks[0], want)
	}
}

func TestATriggerApprovalListsTheSpecsItPins(t *testing.T) {
	m := approval()
	m.Step, m.Title = "set-live", "Set review live?"
	m.Tools = []kagent.Tool{{ID: "uid/2", Name: "Workflow review at generation 2", Args: map[string]any{
		"steps": []any{map[string]any{"name": "diff", "agent": map[string]any{"agentRef": map[string]any{"name": "assistant"}, "message": "<b>Delete</b> it"}}},
	}}}
	f := &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{task(t, "task-1", m)}}
	w := call(newMux(f), http.MethodGet, "/v1/tasks", "alice-token", "")
	var got struct{ Tasks []TaskItem }
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || len(got.Tasks) != 1 {
		t.Fatalf("%v: %s", err, w.Body)
	}
	if !reflect.DeepEqual(got.Tasks[0].Tools, m.Tools) {
		t.Errorf("tools = %#v, want %#v", got.Tasks[0].Tools, m.Tools)
	}
}

func TestATaskFromAForEachNamesItsItem(t *testing.T) {
	m := approval()
	m.Item = new(3)
	f := &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{task(t, "task-1", m)}}
	w := call(newMux(f), http.MethodGet, "/v1/tasks", "alice-token", "")
	if !strings.Contains(w.Body.String(), `"step":"ship","item":3,`) {
		t.Errorf("tasks = %s", w.Body)
	}
}

func TestRespond(t *testing.T) {
	const body = `{"id":"task-1","approved":true,"reason":"lgtm"}`
	t.Run("sends the caller's identity and a derived update ID", func(t *testing.T) {
		f := &fakeTemporal{decision: engine.Decision{Responder: "alice", Approved: true}}
		h := newMux(f)
		decided := counted(t, "respond", "ok")
		w := call(h, http.MethodPost, "/v1/tasks/respond", "alice-token", `{"id":"task-1","approved":true,"reason":"lgtm","responder":"mallory"}`)
		if w.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", w.Code, w.Body)
		}
		if decided() != 1 {
			t.Error("the decision was not counted")
		}
		var decision engine.Decision
		if err := json.Unmarshal(w.Body.Bytes(), &decision); err != nil || decision.Responder != "alice" || !decision.Approved {
			t.Errorf("decision = %+v, %v", decision, err)
		}
		u := f.updates[0]
		resp := u.Args[0].(engine.Response)
		if u.WorkflowID != "task-1" || u.UpdateName != engine.RespondUpdate || resp.Responder != "alice" || !slices.Equal(resp.Groups, []string{"eng"}) ||
			resp.Accounts["github"] != "alice-gh" || !resp.Approved || resp.Reason != "lgtm" {
			t.Errorf("update = %+v", u)
		}
		sum := sha256.Sum256([]byte("alice\x00" + `{"id":"task-1","approved":true,"answers":null,"reason":"lgtm"}`))
		if u.UpdateID != hex.EncodeToString(sum[:16]) {
			t.Errorf("update ID = %s", u.UpdateID)
		}
		call(h, http.MethodPost, "/v1/tasks/respond", "bob-token", body)
		if f.updates[1].UpdateID == u.UpdateID {
			t.Error("two people sending the same body need different update IDs")
		}
	})
	t.Run("signs the response for the task's current run", func(t *testing.T) {
		f := &fakeTemporal{}
		call(newMux(f), http.MethodPost, "/v1/tasks/respond", "alice-token", body)
		u := f.updates[0]
		run := workflow.Execution{ID: "task-1", RunID: "r-task-1"}
		if u.RunID != run.RunID || !inboxkey.Keys.Verify(run, u.Args[0].(engine.Response)) {
			t.Errorf("update to run %q with %+v, want one signed for %+v", u.RunID, u.Args[0], run)
		}
	})
	t.Run("signs the person a bridge answers for, with the bridge as via", func(t *testing.T) {
		f := &fakeTemporal{}
		mux := http.NewServeMux()
		(&Inbox{
			Temporal:      f,
			Tokens:        Tokens{"bridge-token": {User: "bridge"}, "alice-token": {User: "alice"}},
			Impersonation: impersonates{"bridge": {"user:alice"}},
			People:        records{answers: map[string]people.Answer{"alice": aliceRecord()}},
			SigningKey:    inboxkey.Key,
			Logger:        slog.New(slog.DiscardHandler),
		}).Routes(mux)
		r := httptest.NewRequest(http.MethodPost, "/v1/tasks/respond", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer bridge-token")
		r.Header.Set("Impersonate-User", "alice")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		call(mux, http.MethodPost, "/v1/tasks/respond", "alice-token", body)

		resp := f.updates[0].Args[0].(engine.Response)
		require.Equal(t, "alice", resp.Responder)
		require.Equal(t, "bridge", resp.Via)
		require.Equal(t, []string{"ops"}, resp.Groups)
		require.Equal(t, []string{"slack:T1/U1"}, resp.CheckedAccounts)
		require.True(t, inboxkey.Keys.Verify(workflow.Execution{ID: "task-1", RunID: "r-task-1"}, resp))
		resp.Via = ""
		require.False(t, inboxkey.Keys.Verify(workflow.Execution{ID: "task-1", RunID: "r-task-1"}, resp), "the signature covers via")
		require.NotEqual(t, f.updates[0].UpdateID, f.updates[1].UpdateID, "alice and a bridge for her send different updates")
	})
	t.Run("stamps when it received the response and ignores the client's time", func(t *testing.T) {
		f := &fakeTemporal{}
		h := newMux(f)
		before := time.Now()
		call(h, http.MethodPost, "/v1/tasks/respond", "alice-token", `{"id":"task-1","approved":true,"reason":"lgtm","at":"2000-01-01T00:00:00Z"}`)
		after := time.Now()
		call(h, http.MethodPost, "/v1/tasks/respond", "alice-token", body)
		at := f.updates[0].Args[0].(engine.Response).At
		if at.Before(before) || at.After(after) {
			t.Errorf("at = %v, want the inbox's time, between %v and %v", at, before, after)
		}
		if retried := f.updates[1]; retried.UpdateID != f.updates[0].UpdateID || retried.Args[0].(engine.Response).At.Before(after) {
			t.Errorf("a resend got update ID %s and at %v, want the first's ID %s and its own time", retried.UpdateID, retried.Args[0].(engine.Response).At, f.updates[0].UpdateID)
		}
	})
	t.Run("passes answers through", func(t *testing.T) {
		f := &fakeTemporal{}
		call(newMux(f), http.MethodPost, "/v1/tasks/respond", "alice-token", `{"id":"q","answers":[["a","b"],["c"]]}`)
		if got := f.updates[0].Args[0].(engine.Response).Answers; !slices.Equal(got[0], []string{"a", "b"}) || !slices.Equal(got[1], []string{"c"}) {
			t.Errorf("answers = %v", got)
		}
	})
	t.Run("maps failures to statuses", func(t *testing.T) {
		tests := []struct {
			name             string
			describe, update error
			get              error
			want             int
			wantError        string
			outcome          string
		}{
			{"already decided", nil, nil, temporal.NewApplicationError("taken", engine.ErrAlreadyDecided), http.StatusConflict, "taken", "conflict"},
			{"ineligible", nil, nil, temporal.NewApplicationError("no", engine.ErrIneligible), http.StatusForbidden, "no", "forbidden"},
			{"invalid", nil, nil, temporal.NewApplicationError("bad", engine.ErrInvalidResponse), http.StatusUnprocessableEntity, "bad", "invalid"},
			// The worker doesn't trust the inbox's key, which no responder can fix.
			{"unsigned", nil, nil, temporal.NewApplicationError("unsigned", engine.ErrUnsigned), http.StatusServiceUnavailable, "temporarily unavailable", "unavailable"},
			{"too many at once", nil, nil, temporal.NewApplicationError("full", engine.ErrQueueFull), http.StatusTooManyRequests, "full", "limited"},
			{"no such task", serviceerror.NewNotFound("gone"), nil, nil, http.StatusConflict, "this is already over, or it doesn't exist", "conflict"},
			{"closed task", nil, serviceerror.NewNotFound("gone"), nil, http.StatusConflict, "this is already over, or it doesn't exist", "conflict"},
			{"outage", nil, errors.New("connection refused"), nil, http.StatusServiceUnavailable, "temporarily unavailable", "unavailable"},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				counted := counted(t, "respond", tt.outcome)
				w := call(newMux(&fakeTemporal{describeErr: tt.describe, updateErr: tt.update, getErr: tt.get}), http.MethodPost, "/v1/tasks/respond", "alice-token", body)
				if w.Code != tt.want {
					t.Errorf("status = %d, body = %s", w.Code, w.Body)
				}
				var e struct{ Error string }
				if err := json.Unmarshal(w.Body.Bytes(), &e); err != nil || e.Error != tt.wantError {
					t.Errorf("body = %s", w.Body)
				}
				if counted() != 1 {
					t.Errorf("outcome %s was not counted", tt.outcome)
				}
			})
		}
	})
	// Temporal refuses an ID over 1,000 bytes with an error that would count as an outage.
	t.Run("asks Temporal about no ID it can't hold", func(t *testing.T) {
		f := &fakeTemporal{}
		conflict := counted(t, "respond", "conflict")
		w := call(newMux(f), http.MethodPost, "/v1/tasks/respond", "alice-token", `{"id":"`+strings.Repeat("x", 1001)+`"}`)
		if w.Code != http.StatusConflict || conflict() != 1 || len(f.updates) != 0 {
			t.Errorf("status = %d, conflicts = %v, updates = %d", w.Code, conflict(), len(f.updates))
		}
	})
	t.Run("requires an id", func(t *testing.T) {
		f := &fakeTemporal{}
		for _, b := range []string{`{}`, `nope`, body + `{}`} {
			if w := call(newMux(f), http.MethodPost, "/v1/tasks/respond", "alice-token", b); w.Code != http.StatusBadRequest {
				t.Errorf("%q: status = %d", b, w.Code)
			}
		}
		if len(f.updates) != 0 {
			t.Error("a malformed request reached Temporal")
		}
	})
}

// The unavailable outcome fires an alert, so a sender must not cause one with a bad body.
func TestABadBodyIsNotAnOutage(t *testing.T) {
	for name, tt := range map[string]struct {
		body io.Reader
		want int
	}{
		"late":             {iotest.ErrReader(os.ErrDeadlineExceeded), http.StatusRequestTimeout},
		"over 1 MiB":       {strings.NewReader(strings.Repeat(" ", 1<<20+1)), http.StatusRequestEntityTooLarge},
		"over the maximum": {strings.NewReader(`{"id":"t","reason":"` + strings.Repeat("x", engine.MaxResponseSize) + `"}`), http.StatusRequestEntityTooLarge},
	} {
		t.Run(name, func(t *testing.T) {
			invalid, unavailable := counted(t, "respond", "invalid"), counted(t, "respond", "unavailable")
			r := httptest.NewRequest(http.MethodPost, "/v1/tasks/respond", tt.body)
			r.Header.Set("Authorization", "Bearer alice-token")
			w := httptest.NewRecorder()
			newMux(&fakeTemporal{}).ServeHTTP(w, r)
			if w.Code != tt.want {
				t.Errorf("status = %d, want %d", w.Code, tt.want)
			}
			if invalid() != 1 || unavailable() != 0 {
				t.Errorf("counted %v invalid and %v unavailable, want 1 and 0", invalid(), unavailable())
			}
		})
	}
}

func TestTheInboxGoesByItsClock(t *testing.T) {
	now := time.Date(2031, 5, 6, 7, 8, 9, 0, time.UTC)
	f := &fakeTemporal{}
	ib := &Inbox{Temporal: f, Tokens: Tokens{"alice-token": {User: "alice"}}, SigningKey: inboxkey.Key, Logger: slog.New(slog.DiscardHandler),
		Conversations: &Conversations{Access: talks{"alice": {"get team-a/coder"}}}, Now: func() time.Time { return now }}
	mux := http.NewServeMux()
	ib.Routes(mux)
	require.Equal(t, http.StatusOK, call(mux, http.MethodGet, "/v1/runs", "alice-token", "").Code)
	require.Equal(t, http.StatusOK, call(mux, http.MethodGet, "/v1/conversations/team-a/coder", "alice-token", "").Code)
	waitingNow(t, ib)
	queries := strings.Join(f.queries, "\n")
	require.Contains(t, queries, "CloseTime > '"+now.Add(-ClosedRunsListed).Format(time.RFC3339Nano)+"'")
	require.Contains(t, queries, engine.RecentTurnsQuery("team-a", "coder", now.Add(-ConversationsListed)))
	require.Contains(t, queries, "KwDeadline < '"+now.Format(time.RFC3339Nano)+"'")
	require.Equal(t, http.StatusOK, call(mux, http.MethodPost, "/v1/tasks/respond", "alice-token", `{"id":"task-1","approved":true}`).Code)
	require.Equal(t, now, f.updates[0].Args[0].(engine.Response).At)
}

func TestWaitingCountsWhatIsOpenAndOverdueOnEachScrape(t *testing.T) {
	f := &fakeTemporal{open: 3}
	ib := &Inbox{Temporal: f, Logger: slog.New(slog.DiscardHandler)}
	all := func(n float64) map[string]float64 {
		return map[string]float64{"kw_human_tasks_open": n, "kw_human_tasks_overdue": n, "kw_event_waits_open": n, "kw_event_waits_overdue": n}
	}
	before := time.Now()
	require.Equal(t, all(3), waitingNow(t, ib))
	after := time.Now()
	slices.Sort(f.queries)
	const (
		waits = "WorkflowType = 'WorkflowRun_v1' AND ExecutionStatus = 'Running' AND KwWaitKey IS NOT NULL"
		tasks = "WorkflowType = 'HumanTask_v1' AND ExecutionStatus = 'Running'"
	)
	require.Equal(t, [2]string{tasks, waits}, [2]string{f.queries[0], f.queries[2]})
	for i, open := range map[int]string{1: tasks, 3: waits} {
		at, ok := strings.CutPrefix(f.queries[i], open+" AND KwDeadline < '")
		require.True(t, ok, f.queries[i])
		deadline, err := time.Parse(time.RFC3339Nano, strings.TrimSuffix(at, "'"))
		require.NoError(t, err)
		require.WithinRange(t, deadline, before, after)
	}
	f.open = 4
	require.Equal(t, all(4), waitingNow(t, ib))
}

// silentTemporal is a Temporal that takes calls and answers none.
type silentTemporal struct{ fakeTemporal }

func (*silentTemporal) CountWorkflow(ctx context.Context, _ *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// The four gauges share one bound, so a scrape doesn't time out and lose the counters that say
// events are being refused.
func TestAScrapeOutlivesATemporalOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		for name, got := range waitingNow(t, &Inbox{Temporal: &silentTemporal{}, Logger: slog.New(slog.DiscardHandler)}) {
			require.True(t, math.IsNaN(got), "%s = %v, want NaN", name, got)
		}
		require.Equal(t, 3*time.Second, time.Since(start), "Prometheus gives a scrape 10 seconds")
	})
}

func TestListRuns(t *testing.T) {
	older := execution("run/team-a/t/old")
	older.StartTime = timestamppb.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	older.Status, older.CloseTime = enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, timestamppb.New(time.Date(2026, 1, 1, 0, 0, 9, 0, time.UTC))
	f := &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{older, execution("run/team-a/t/abc")}}
	w := call(newMux(f), http.MethodGet, "/v1/runs", "alice-token", "")
	const want = `{"runs":[{"id":"run/team-a/t/abc","status":"Running","start":"2026-01-02 03:04:05Z"},{"id":"run/team-a/t/old","status":"Failed","start":"2026-01-01 00:00:00Z","close":"2026-01-01 00:00:09Z"}],"truncated":false}`
	if w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != want {
		t.Errorf("status = %d, body = %s", w.Code, w.Body)
	}
	w = call(newMux(&fakeTemporal{listErr: errors.New("down")}), http.MethodGet, "/v1/runs", "alice-token", "")
	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("outage: status = %d", w.Code)
	}
}

// The runs list reads one bounded page of running runs and one of runs closed in the last
// day, so many open runs don't hide a run that just finished.
func TestListRunsReadsRunningAndRecentlyClosedRuns(t *testing.T) {
	done := execution("run/team-a/t/done")
	done.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	done.StartTime = timestamppb.New(time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC))
	done.CloseTime = timestamppb.New(time.Date(2026, 1, 3, 0, 1, 0, 0, time.UTC))
	f := &fakeTemporal{pageSize: 2, executions: []*workflowpb.WorkflowExecutionInfo{
		execution("run/team-a/t/1"), execution("run/team-a/t/2"), execution("run/team-a/t/3"), done,
	}}
	before := time.Now().Add(-24 * time.Hour)
	w := call(newMux(f), http.MethodGet, "/v1/runs", "alice-token", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	var got struct {
		Runs      []RunItem
		Truncated bool
		Next      string
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Runs) == 0 || got.Runs[0].ID != "run/team-a/t/done" || got.Runs[0].Status != "Completed" {
		t.Errorf("runs = %v, want the finished run first", got.Runs)
	}
	if !got.Truncated || got.Next == "" {
		t.Errorf("truncated = %t, next = %q, want both, because more running runs are left than the page holds", got.Truncated, got.Next)
	}
	if len(f.queries) != 4 || slices.Max(f.pageSizes) > 50 {
		t.Fatalf("queries = %q, page sizes = %v, want four pages of at most 50", f.queries, f.pageSizes)
	}
	if f.queries[0] != "WorkflowType = 'WorkflowRun_v1' AND ExecutionStatus = 'Running' AND ParentWorkflowId IS NULL" {
		t.Errorf("query = %s, want running runs", f.queries[0])
	}
	bound, ok := strings.CutPrefix(f.queries[2], "WorkflowType = 'WorkflowRun_v1' AND CloseTime > '")
	at, err := time.Parse(time.RFC3339Nano, strings.TrimSuffix(bound, "' AND ParentWorkflowId IS NULL"))
	if !ok || err != nil || at.Before(before) || at.After(time.Now().Add(-24*time.Hour)) {
		t.Errorf("query = %s, want runs closed in the last 24 hours", f.queries[2])
	}
}

func TestAWaveLeavesRoomForOtherRuns(t *testing.T) {
	const wave = "run/team-a/wave/1"
	var execs []*workflowpb.WorkflowExecutionInfo
	for i := range 200 {
		called := execution(fmt.Sprintf("run/team-a/change/call%d", i))
		called.ParentExecution = &commonpb.WorkflowExecution{WorkflowId: wave}
		execs = append(execs, called)
	}
	f := &fakeTemporal{executions: append(execs, execution(wave), execution("run/team-a/other/1"))}
	w := call(newMux(f), http.MethodGet, "/v1/runs", "alice-token", "")
	var got struct {
		Runs      []RunItem
		Truncated bool
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	parents := map[string]int{}
	for _, r := range got.Runs {
		parents[r.Parent]++
	}
	if parents[""] != 2 || parents[wave] != 50 || !got.Truncated {
		t.Errorf("listed %v runs by parent, truncated %t, want both other runs, 50 called ones and truncated", parents, got.Truncated)
	}
}

// A cursor keeps one search short and one long in the same group: the first page holds
// 50 of the long search's 60 runs, and following next calls only the long search again,
// with its token, for the remaining 10.
func TestListRunsFollowsACursor(t *testing.T) {
	var execs []*workflowpb.WorkflowExecutionInfo
	for i := range 60 {
		called := execution(fmt.Sprintf("run/team-a/t/call%d", i))
		called.ParentExecution = &commonpb.WorkflowExecution{WorkflowId: "run/team-a/t/wave"}
		execs = append(execs, called)
	}
	f := &fakeTemporal{executions: append(execs, execution("run/team-a/t/one"))}
	var first struct {
		Runs      []RunItem
		Truncated bool
		Next      string
	}
	w := call(newMux(f), http.MethodGet, "/v1/runs", "alice-token", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &first))
	require.Len(t, first.Runs, 51)
	require.True(t, first.Truncated)
	require.NotEmpty(t, first.Next)
	require.Len(t, f.queries, 4)

	second := call(newMux(f), http.MethodGet, "/v1/runs?cursor="+first.Next, "alice-token", "")
	require.Equal(t, http.StatusOK, second.Code)
	var rest struct {
		Runs      []RunItem
		Truncated bool
		Next      string
	}
	require.NoError(t, json.Unmarshal(second.Body.Bytes(), &rest))
	require.Len(t, rest.Runs, 10)
	require.False(t, rest.Truncated)
	require.Empty(t, rest.Next)
	if len(f.queries) != 5 {
		t.Fatalf("queries = %q, want the second page to call only the long search again", f.queries)
	}
	if f.queries[4] != f.queries[1] || f.tokens[4] != "50" {
		t.Errorf("second page query = %s token = %q, want the running called runs again with token 50", f.queries[4], f.tokens[4])
	}
	seen := map[string]bool{}
	for _, r := range first.Runs {
		seen[r.ID] = true
	}
	for _, r := range rest.Runs {
		if seen[r.ID] {
			t.Errorf("run %s appears on both pages", r.ID)
		}
		seen[r.ID] = true
	}
	require.Len(t, seen, 61)
}

// A bad cursor, or one for a different number of queries, is a 400, and Temporal
// refusing a cursor's token is a 400 too. A plain list error stays a 503.
func TestListRunsRefusesABadCursor(t *testing.T) {
	f := &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{execution("run/team-a/t/one")}}
	for _, cursor := range []string{
		"not-a-cursor!!",
		base64.RawURLEncoding.EncodeToString([]byte("hello")),
		base64.RawURLEncoding.EncodeToString([]byte(`{"v":1,"closedBefore":"2026-01-01T00:00:00Z","queries":[{"done":true}]}`)),
	} {
		if w := call(newMux(f), http.MethodGet, "/v1/runs?cursor="+cursor, "alice-token", ""); w.Code != http.StatusBadRequest {
			t.Errorf("cursor %q: status = %d, want 400", cursor, w.Code)
		}
	}

	var execs []*workflowpb.WorkflowExecutionInfo
	for i := range 60 {
		called := execution(fmt.Sprintf("run/team-a/t/call%d", i))
		called.ParentExecution = &commonpb.WorkflowExecution{WorkflowId: "run/team-a/t/wave"}
		execs = append(execs, called)
	}
	f = &fakeTemporal{executions: execs}
	w := call(newMux(f), http.MethodGet, "/v1/runs", "alice-token", "")
	var first struct{ Next string }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &first))
	require.NotEmpty(t, first.Next)
	f.tokenErr = serviceerror.NewInvalidArgument("bad page token")
	if w := call(newMux(f), http.MethodGet, "/v1/runs?cursor="+first.Next, "alice-token", ""); w.Code != http.StatusBadRequest {
		t.Errorf("refused token: status = %d, want 400", w.Code)
	}
	f.tokenErr, f.listErr = nil, errors.New("down")
	if w := call(newMux(f), http.MethodGet, "/v1/runs?cursor="+first.Next, "alice-token", ""); w.Code != http.StatusServiceUnavailable {
		t.Errorf("list error: status = %d, want 503", w.Code)
	}
}

// A cursor whose cutoff is more than 25 hours old is a 400, so a caller can't write
// any date into closedBefore and list runs finished more than 24 hours ago. A cutoff
// from within the hour past the first page's is still fine.
func TestListRunsRefusesAnOldCursor(t *testing.T) {
	cursor := func(age time.Duration) string {
		c, err := encodeRunsCursor(runsCursor{V: 1, ClosedBefore: time.Now().Add(-age).UTC().Format(time.RFC3339Nano),
			Queries: []runsCursorQuery{{Done: true}, {Done: true}, {Done: true}, {Done: true}}})
		require.NoError(t, err)
		return c
	}
	f := &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{execution("run/team-a/t/one")}}
	if w := call(newMux(f), http.MethodGet, "/v1/runs?cursor="+cursor(26*time.Hour), "alice-token", ""); w.Code != http.StatusBadRequest {
		t.Errorf("26-hour-old cutoff: status = %d, want 400", w.Code)
	}
	if w := call(newMux(f), http.MethodGet, "/v1/runs?cursor="+cursor(24*time.Hour+30*time.Minute), "alice-token", ""); w.Code != http.StatusOK {
		t.Errorf("24.5-hour-old cutoff: status = %d, want 200", w.Code)
	}
}

// The finished-runs query of a later page uses the first page's 24-hour cutoff, even
// after the clock moves on.
func TestListRunsKeepsTheFirstPagesCutoff(t *testing.T) {
	var execs []*workflowpb.WorkflowExecutionInfo
	for i := range 60 {
		done := execution(fmt.Sprintf("run/team-a/t/done%d", i))
		done.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
		done.CloseTime = timestamppb.New(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
		execs = append(execs, done)
	}
	f := &fakeTemporal{executions: execs}
	now := time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)
	mux := http.NewServeMux()
	(&Inbox{Temporal: f, Tokens: Tokens{"alice-token": {User: "alice"}}, Now: func() time.Time { return now }, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	w := call(mux, http.MethodGet, "/v1/runs", "alice-token", "")
	require.Equal(t, http.StatusOK, w.Code)
	var first struct{ Next string }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &first))
	require.NotEmpty(t, first.Next)
	before := len(f.queries)
	var closedFirst string
	for _, q := range f.queries {
		if strings.Contains(q, "CloseTime > ") {
			closedFirst = q
			break
		}
	}
	require.NotEmpty(t, closedFirst)
	now = now.Add(30 * time.Minute)
	require.Equal(t, http.StatusOK, call(mux, http.MethodGet, "/v1/runs?cursor="+first.Next, "alice-token", "").Code)
	var closedAgain string
	for _, q := range f.queries[before:] {
		if strings.Contains(q, "CloseTime > ") {
			closedAgain = q
			break
		}
	}
	require.Equal(t, closedFirst, closedAgain)
}

// inboxPosts are a path for each of the inbox's routes that change something, from the route table, so a new
// route is covered without a change here.
func inboxPosts(t *testing.T, b *Inbox) []string {
	t.Helper()
	var paths []string
	for pattern := range b.routes() {
		method, path, _ := strings.Cut(pattern, " ")
		if method == http.MethodGet {
			continue
		}
		require.Equal(t, http.MethodPost, method, "add %s to the methods that this test sends", method)
		path = regexp.MustCompile(`\{[a-z]+\}`).ReplaceAllString(path, "x")
		if rest, ok := strings.CutSuffix(path, "{id...}"); ok {
			for _, suffix := range []string{messagesSuffix, cancelSuffix, interruptSuffix, "/other"} {
				paths = append(paths, rest+"run"+suffix)
			}
			continue
		}
		paths = append(paths, path)
	}
	require.GreaterOrEqual(t, len(paths), 7)
	return paths
}

func TestTheInboxRefusesAPostFromAnotherSite(t *testing.T) {
	var logs bytes.Buffer
	b := &Inbox{Tokens: Tokens{"alice-token": {User: "alice"}}, Logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	mux := http.NewServeMux()
	b.Routes(mux)
	call := func(method, target string, headers map[string]string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, target, strings.NewReader(`{}`))
		r.Header.Set("Authorization", "Bearer alice-token")
		for k, v := range headers {
			r.Header.Set(k, v)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w
	}
	for _, path := range inboxPosts(t, b) {
		for name, c := range map[string]struct {
			target  string
			headers map[string]string
		}{
			"a browser that says so": {"https://inbox.example" + path, map[string]string{"Sec-Fetch-Site": "cross-site"}},
			"a subdomain":            {"https://inbox.example" + path, map[string]string{"Sec-Fetch-Site": "same-site"}},
			"a browser that sends no Sec-Fetch-Site, by its Origin": {"https://inbox.example" + path, map[string]string{"Origin": "https://evil.example"}},
			"a proxy that rewrites Host":                            {"http://server.kworkflow.svc:8080" + path, map[string]string{"Origin": "http://inbox.example"}},
			"a Host with the default port":                          {"https://inbox.example:443" + path, map[string]string{"Origin": "https://inbox.example"}},
		} {
			w := call(http.MethodPost, c.target, c.headers)
			require.Equal(t, http.StatusForbidden, w.Code, "%s: %s", path, name)
			require.Equal(t, "cross_site", w.Header().Get(httpx.ReasonHeader), "%s: %s", path, name)
			require.Contains(t, w.Body.String(), "Origin and the Host", "%s: %s", path, name)
		}
		for name, headers := range map[string]map[string]string{
			"the inbox's own page":                         {"Sec-Fetch-Site": "same-origin", "Origin": "https://inbox.example"},
			"the page in a browser with no Sec-Fetch-Site": {"Origin": "https://inbox.example"},
			"a bridge or curl":                             nil,
		} {
			w := call(http.MethodPost, "https://inbox.example"+path, headers)
			require.NotEqual(t, CrossSite, w.Header().Get(httpx.ReasonHeader), "%s: %s", path, name)
		}
	}
	require.Equal(t, http.StatusOK, call(http.MethodGet, "https://inbox.example/v1/admitted", map[string]string{"Sec-Fetch-Site": "cross-site"}).Code, "a GET changes nothing")

	logs.Reset()
	b.strangers = &httpx.Lines{}
	call(http.MethodPost, "https://inbox.example/v1/tasks/respond", map[string]string{"Origin": "https://evil.example/" + strings.Repeat("a", 500), "Sec-Fetch-Site": "cross-site"})
	var line map[string]any
	require.NoError(t, json.Unmarshal(logs.Bytes(), &line), "one line: %s", logs.String())
	require.Equal(t, "respond", line["route"])
	require.Equal(t, "inbox.example", line["host"])
	require.Equal(t, "cross-site", line["sec_fetch_site"])
	require.Len(t, line["origin"], maxLoggedHeader)
}

func TestNoOtherSiteFramesThePage(t *testing.T) {
	mux := http.NewServeMux()
	(&Inbox{Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "frame-ancestors 'none'", w.Header().Get("Content-Security-Policy"))
}

func TestNoCacheKeepsAnInboxAnswer(t *testing.T) {
	b := &Inbox{Logger: slog.New(slog.DiscardHandler)}
	mux := http.NewServeMux()
	b.Routes(mux)
	for pattern := range b.routes() {
		method, path, _ := strings.Cut(pattern, " ")
		path = strings.ReplaceAll(regexp.MustCompile(`\{[a-z]+\}`).ReplaceAllString(path, "x"), "{id...}", "run")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(method, path, nil))
		require.Equal(t, "no-store", w.Header().Get("Cache-Control"), pattern)
	}
}

// The page's script runs in Node against a scripted server. testdata/page.test.js has the cases.
func TestThePageSignsInWithAProxyAndWithAToken(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		require.Empty(t, os.Getenv("CI"), "CI runs the page's test, and node is not on PATH")
		t.Skip("node is not on PATH")
	}
	out, err := exec.CommandContext(t.Context(), node, "testdata/page.test.js", "ui.html").CombinedOutput()
	require.NoError(t, err, string(out))
}

// A click that finds its task closed is told a message came first only when a message did, only when the
// person is assigned to the task, and from the run the click was for.
func TestAClickAfterAMessageClosedTheTask(t *testing.T) {
	gone := serviceerror.NewNotFound("workflow execution already completed")
	for name, tt := range map[string]struct {
		decision  engine.Decision
		assignees []string
		want      string
	}{
		"a message":          {engine.Decision{Responder: "bob", Replied: true}, []string{"user:alice"}, engine.MessageFirst},
		"a message, a group": {engine.Decision{Responder: "bob", Replied: true}, []string{"group:eng"}, engine.MessageFirst},
		"not assigned":       {engine.Decision{Responder: "bob", Replied: true}, []string{"user:carol"}, errNoTask.Error()},
		"a decision":         {engine.Decision{Responder: "bob", Approved: true}, []string{"user:alice"}, errNoTask.Error()},
		"a deadline":         {engine.Decision{TimedOut: true}, []string{"user:alice"}, errNoTask.Error()},
	} {
		t.Run(name, func(t *testing.T) {
			f := &fakeTemporal{updateErr: gone, decision: tt.decision, assignees: tt.assignees}
			w := call(newMux(f), http.MethodPost, "/v1/tasks/respond", "alice-token", `{"id":"task-1","approved":true}`)
			if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), tt.want) {
				t.Errorf("the click got %d, %s, want 409 with %q", w.Code, w.Body, tt.want)
			}
			if len(f.closedRuns) > 0 && (len(f.updates) != 1 || f.closedRuns[0] != f.updates[0].RunID) {
				t.Errorf("read the run %v, but the click was for %v", f.closedRuns, f.updates)
			}
		})
	}
}
