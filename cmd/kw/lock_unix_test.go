//go:build unix

package main

import (
	"io"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAnotherProgramKeepsTheSignIn(t *testing.T) {
	p := newFakeProvider(t)
	dir := t.TempDir()
	f, err := p.signIn(t, dir).lock(t.Context())
	require.NoError(t, err)
	defer f.Close()
	was := lockTimeout
	lockTimeout = 50 * time.Millisecond
	defer func() { lockTimeout = was }()
	ended := make(chan error, 1)
	s := p.signIn(t, dir)
	go func() { ended <- s.start(t.Context(), io.Discard) }()
	select {
	case err := <-ended:
		require.ErrorContains(t, err, "another kw holds")
	case <-time.After(10 * time.Second):
		t.Fatal("kw still waits for the lock")
	}
}

func TestSigningInNeedsATerminal(t *testing.T) {
	const issuer = "KW_TEST_ISSUER"
	if p := os.Getenv(issuer); p != "" {
		env := map[string]string{"HOME": t.TempDir(), "KWORKFLOW_SERVER": "https://inbox.example.com", "KWORKFLOW_OIDC_ISSUER": p, "KWORKFLOW_OIDC_CLIENT_ID": "kw"}
		require.ErrorContains(t, start(t.Context(), nil, func(k string) string { return env[k] }, io.Discard), "kw needs a terminal")
		return
	}
	p := newFakeProvider(t)
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSigningInNeedsATerminal$", "-test.timeout=20s")
	cmd.Env = append(os.Environ(), issuer+"="+p.URL)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true} // A new session has no terminal.
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	require.Zero(t, p.codes)
}
