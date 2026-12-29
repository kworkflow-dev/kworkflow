package engine_test

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// refusedThenDecided sends bad at one minute and a valid response at two, and checks
// that bad was refused as unsigned and left the task for the valid one to decide.
func refusedThenDecided(t *testing.T, bad engine.Response) {
	t.Helper()
	env := newEnv(t, nil)
	refused := respondUnsigned(env, time.Minute, bad)
	respond(env, 2*time.Minute, engine.Response{Responder: "alice", Answers: [][]string{{"B"}}})
	env.ExecuteWorkflow(engine.HumanTaskWorkflowName, question())
	if got := rejectionType(t, refused); got != engine.ErrUnsigned {
		t.Errorf("rejection = %s (%v), want %s", got, refused.rejected, engine.ErrUnsigned)
	}
	var d engine.Decision
	if err := env.GetWorkflowResult(&d); err != nil {
		t.Fatal(err)
	}
	if d.Responder != "alice" || d.Answers[0][0] != "B" {
		t.Errorf("decision = %+v, want alice's B", d)
	}
}

// Anyone Temporal accepts can send the update, so without the inbox's signature an
// assignee's name decides nothing.
func TestAnUnsignedResponseIsRefused(t *testing.T) {
	refusedThenDecided(t, engine.Response{Responder: "alice", Answers: [][]string{{"A"}}, At: time.Now()})
}

func TestAChangedSignedResponseIsRefused(t *testing.T) {
	for name, change := range map[string]func(*engine.Response){
		"responder": func(r *engine.Response) { r.Responder = "alice" },
		"groups":    func(r *engine.Response) { r.Groups = []string{"reviewers"} },
		"accounts":  func(r *engine.Response) { r.Accounts = map[string]string{"github": "octocat"} },
		"approved":  func(r *engine.Response) { r.Approved = true },
		"answers":   func(r *engine.Response) { r.Answers = [][]string{{"B"}} },
		"reason":    func(r *engine.Response) { r.Reason = "lgtm" },
		"at":        func(r *engine.Response) { r.At = r.At.Add(-time.Hour) },
		"signature": func(r *engine.Response) { r.Signature[0] ^= 1 },
	} {
		t.Run(name, func(t *testing.T) {
			r := inboxkey.Sign(testTask, engine.Response{Responder: "mallory", Answers: [][]string{{"A"}}, At: time.Now()})
			change(&r)
			refusedThenDecided(t, r)
		})
	}
}

func TestASignatureForAnotherTaskIsRefused(t *testing.T) {
	for name, task := range map[string]workflow.Execution{
		"another task":               {ID: "another-task", RunID: testTask.RunID},
		"another run of the task ID": {ID: testTask.ID, RunID: "an-earlier-run"},
	} {
		t.Run(name, func(t *testing.T) {
			refusedThenDecided(t, inboxkey.Sign(task, engine.Response{Responder: "alice", Answers: [][]string{{"A"}}, At: time.Now()}))
		})
	}
}

// A worker that trusts two keys accepts responses signed with either, so the inbox's key
// can change while tasks are open.
func TestResponsesSignedWithEitherTrustedKeyDecide(t *testing.T) {
	key := func(seed byte) ed25519.PrivateKey {
		return ed25519.NewKeyFromSeed(bytes.Repeat([]byte{seed}, ed25519.SeedSize))
	}
	old, current, other := key(1), key(2), key(3)
	trusted := engine.ResponseKeys{old.Public().(ed25519.PublicKey), current.Public().(ed25519.PublicKey)}
	for name, tt := range map[string]struct {
		key  ed25519.PrivateKey
		want string
	}{
		"the old key":      {old, ""},
		"the current key":  {current, ""},
		"an untrusted key": {other, engine.ErrUnsigned},
	} {
		t.Run(name, func(t *testing.T) {
			env := testutil.WorkflowEnv(newSuite())
			engine.Register(env, &engine.Activities{}, trusted)
			got := respondUnsigned(env, time.Minute, engine.SignResponse(tt.key, testTask, engine.Response{Responder: "alice", Answers: [][]string{{"A"}}}))
			env.ExecuteWorkflow(engine.HumanTaskWorkflowName, question())
			if tt.want == "" {
				if got.rejected != nil || got.decision == nil || got.decision.Responder != "alice" {
					t.Fatalf("rejected %v, decision %+v", got.rejected, got.decision)
				}
				return
			}
			if rejectionType(t, got) != tt.want {
				t.Errorf("rejection = %v, want %s", got.rejected, tt.want)
			}
		})
	}
}

func TestResponseKeysLoadFromPEM(t *testing.T) {
	keyFile, dir := inboxkey.Files(t)
	key, err := engine.LoadSigningKey(keyFile)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := engine.LoadResponseKeys(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !key.Equal(inboxkey.Key) || len(keys) != 1 || !keys[0].Equal(inboxkey.Key.Public()) {
		t.Errorf("loaded %x and %x, want the inbox key and its public half", key, keys)
	}

	if _, err := engine.LoadResponseKeys(t.TempDir()); err == nil || !strings.Contains(err.Error(), "no PEM PUBLIC KEY") {
		t.Errorf("an empty directory loaded: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "private.pem"), mustRead(t, keyFile), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.LoadResponseKeys(dir); err == nil || !strings.Contains(err.Error(), "PRIVATE KEY") {
		t.Errorf("a private key among the public ones loaded: %v", err)
	}
	if _, err := engine.LoadSigningKey(filepath.Join(dir, "inbox.pem")); err == nil {
		t.Error("a public key loaded as the signing key")
	}
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// A key the worker can't read must stop it, or a rotation would trust only the old key.
func TestResponseKeysRefuseTextThatIsNotAKey(t *testing.T) {
	_, dir := inboxkey.Files(t)
	key := string(mustRead(t, filepath.Join(dir, "inbox.pem")))
	lines := strings.Split(key, "\n")
	garbled := strings.Replace(key, lines[1][:8], "!!!!!!!!", 1)
	for name, second := range map[string]string{
		"a garbled key":              garbled,
		"a truncated key":            strings.Join(lines[:2], "\n"),
		"a key folded onto one line": strings.ReplaceAll(strings.TrimSpace(key), "\n", " "),
		"text after a key":           key + "trailing\n",
		"a garbled key before a key": garbled + key,
		"an empty file":              "",
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "key-0.pem"), []byte(key), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "key-1.pem"), []byte(second), 0o600); err != nil {
				t.Fatal(err)
			}
			if keys, err := engine.LoadResponseKeys(dir); err == nil || !strings.Contains(err.Error(), "key-1.pem") {
				t.Errorf("loaded %d keys, err %v; want an error naming key-1.pem", len(keys), err)
			}
		})
	}
}

// The inbox and the workers upgrade one at a time, so a worker must accept what the last
// release's inbox signed.
func TestAResponseTheLastReleaseSignedVerifies(t *testing.T) {
	r := engine.Response{Responder: "alice", Answers: [][]string{{"A"}}, At: time.Unix(1700000000, 0).UTC()}
	body, err := json.Marshal(struct {
		Task     string          `json:"task"`
		Run      string          `json:"run"`
		Response engine.Response `json:"response"`
	}{testTask.ID, testTask.RunID, r})
	if err != nil {
		t.Fatal(err)
	}
	r.Signature = ed25519.Sign(inboxkey.Key, append([]byte("kagent-workflows respond v1\n"), body...))
	if !inboxkey.Keys.Verify(testTask, r) {
		t.Error("a response signed the way release 0.21 signs doesn't verify")
	}
}
