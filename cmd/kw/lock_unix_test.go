//go:build unix

package main

import (
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAnotherProgramKeepsTheSignIn(t *testing.T) {
	p := newFakeProvider(t)
	path := filepath.Join(t.TempDir(), "sign-in.json")
	f, err := p.signIn(t, path).open(t.Context())
	require.NoError(t, err)
	defer f.Close()
	was := lockTimeout
	lockTimeout = 50 * time.Millisecond
	defer func() { lockTimeout = was }()
	require.ErrorContains(t, p.signIn(t, path).start(t.Context(), io.Discard), "another kw holds")
}
