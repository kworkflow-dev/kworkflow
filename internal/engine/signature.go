package engine

import (
	"bytes"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"go.temporal.io/sdk/workflow"
)

// ResponseKeys are the Ed25519 public keys a human task accepts responses signed with.
// More than one lets the inbox's key rotate.
type ResponseKeys []ed25519.PublicKey

// SignResponse signs r for one run of one task, so the signature is refused on any other.
func SignResponse(key ed25519.PrivateKey, task workflow.Execution, r Response) Response {
	r.Signature = ed25519.Sign(key, signed(task, r))
	return r
}

// Verify says whether one of k signed r for the task run task.
func (k ResponseKeys) Verify(task workflow.Execution, r Response) bool {
	message := signed(task, r)
	return slices.ContainsFunc(k, func(key ed25519.PublicKey) bool { return ed25519.Verify(key, message, r.Signature) })
}

// signed is what a signature covers: the task's workflow and run IDs and every field of
// the response but the signature. The prefix keeps the name earlier releases used, so a
// worker accepts what an older inbox signed (TestAResponseTheLastReleaseSignedVerifies).
func signed(task workflow.Execution, r Response) []byte {
	r.Signature = nil
	body, _ := json.Marshal(struct {
		Task     string   `json:"task"`
		Run      string   `json:"run"`
		Response Response `json:"response"`
	}{task.ID, task.RunID, r})
	return append([]byte("kagent-workflows respond v1\n"), body...)
}

// LoadSigningKey reads the inbox's Ed25519 private key from a PKCS #8 PEM file, as
// openssl genpkey -algorithm ed25519 writes it.
func LoadSigningKey(path string) (ed25519.PrivateKey, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "PRIVATE KEY" {
		return nil, fmt.Errorf("%s holds no PEM PRIVATE KEY", path)
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	ed, ok := key.(ed25519.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("%s holds a %T, want an Ed25519 key", path, key)
	}
	return ed, nil
}

// LoadResponseKeys reads the PEM PUBLIC KEYs in the files of dir, such as a mounted
// ConfigMap, as openssl pkey -pubout writes them. It refuses a file that holds anything
// else, so a key it can't read is an error and the worker doesn't start
// (TestResponseKeysRefuseTextThatIsNotAKey and
// TestStartupRefusesAnIncompleteConfiguration).
func LoadResponseKeys(dir string) (ResponseKeys, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var keys ResponseKeys
	for _, e := range entries {
		// A mounted ConfigMap also holds Kubernetes' own ..data entries.
		if strings.HasPrefix(e.Name(), "..") {
			continue
		}
		path := filepath.Join(dir, e.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		file, err := parsePublicKeys(data)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		keys = append(keys, file...)
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("%s holds no PEM PUBLIC KEY", dir)
	}
	return keys, nil
}

func parsePublicKeys(data []byte) (ResponseKeys, error) {
	begin := []byte("-----BEGIN ")
	var keys ResponseKeys
	for rest := bytes.TrimSpace(data); len(rest) > 0; rest = bytes.TrimSpace(rest) {
		before := rest
		var block *pem.Block
		block, rest = pem.Decode(rest)
		// pem.Decode skips text it can't read, so the block must start the text and be the
		// only one it consumed.
		if block == nil || !bytes.HasPrefix(before, begin) || bytes.Count(before[:len(before)-len(rest)], begin) != 1 {
			return nil, errors.New("holds text that isn't a PEM block")
		}
		if block.Type != "PUBLIC KEY" {
			return nil, fmt.Errorf("holds a PEM %s, want PUBLIC KEY", block.Type)
		}
		key, err := x509.ParsePKIXPublicKey(block.Bytes)
		if err != nil {
			return nil, err
		}
		ed, ok := key.(ed25519.PublicKey)
		if !ok {
			return nil, fmt.Errorf("holds a %T, want an Ed25519 key", key)
		}
		keys = append(keys, ed)
	}
	if len(keys) == 0 {
		return nil, errors.New("holds no PEM PUBLIC KEY")
	}
	return keys, nil
}
