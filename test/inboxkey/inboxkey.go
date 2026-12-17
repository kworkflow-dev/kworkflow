// Package inboxkey is a fixed response signing key for tests, which play the inbox.
package inboxkey

import (
	"bytes"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"

	"go.temporal.io/sdk/workflow"

	"github.com/jayaras/kagent-workflows/internal/engine"
)

// Key signs responses, and Keys verify them.
var (
	Key  = ed25519.NewKeyFromSeed(bytes.Repeat([]byte{7}, ed25519.SeedSize))
	Keys = engine.ResponseKeys{Key.Public().(ed25519.PublicKey)}
)

// Sign signs r with Key for the task run task.
func Sign(task workflow.Execution, r engine.Response) engine.Response {
	return engine.SignResponse(Key, task, r)
}

// Files writes Key and its public half as PEM, as --response-signing-key and
// --response-keys-dir read them, and returns the key's file and the public key's directory.
func Files(t testing.TB) (keyFile, publicDir string) {
	t.Helper()
	dir := t.TempDir()
	private, err := x509.MarshalPKCS8PrivateKey(Key)
	if err != nil {
		t.Fatal(err)
	}
	public, err := x509.MarshalPKIXPublicKey(Key.Public())
	if err != nil {
		t.Fatal(err)
	}
	keyFile, publicDir = filepath.Join(dir, "key.pem"), filepath.Join(dir, "public")
	if err := os.Mkdir(publicDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(publicDir, "inbox.pem"), pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: public}), 0o600); err != nil {
		t.Fatal(err)
	}
	return keyFile, publicDir
}
